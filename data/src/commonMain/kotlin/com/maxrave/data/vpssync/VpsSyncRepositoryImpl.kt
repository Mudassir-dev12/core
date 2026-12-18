package com.maxrave.data.vpssync

import com.maxrave.data.db.SyncDao
import com.maxrave.data.db.datasource.LocalDataSource
import com.maxrave.data.librarysync.EventWire
import com.maxrave.data.librarysync.ON
import com.maxrave.data.librarysync.SyncApplying
import com.maxrave.data.librarysync.SyncChangeRecorder
import com.maxrave.data.librarysync.SyncKind
import com.maxrave.data.librarysync.SyncOp
import com.maxrave.data.librarysync.SyncPrefs
import com.maxrave.data.librarysync.SyncSnapshot
import com.maxrave.data.librarysync.newSyncId
import com.maxrave.data.librarysync.nowMillis
import com.maxrave.data.librarysync.storedMillisToDateTime
import com.maxrave.data.librarysync.toEntity
import com.maxrave.data.librarysync.toRef
import com.maxrave.data.librarysync.toStoredMillis
import com.maxrave.data.librarysync.millisToWall
import com.maxrave.data.loginsync.LoginSyncStore
import com.maxrave.data.loginsync.services
import com.maxrave.domain.data.entities.LocalPlaylistEntity
import com.maxrave.domain.data.entities.PairSongLocalPlaylist
import com.maxrave.domain.data.entities.analytics.PlaybackEventEntity
import com.maxrave.domain.data.model.loginsync.LoginSyncService
import com.maxrave.domain.extension.now
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.repository.CommonRepository
import com.maxrave.domain.repository.PlaylistTrimWire
import com.maxrave.domain.repository.VpsSyncRepository
import com.maxrave.domain.repository.VpsSyncResult
import com.maxrave.domain.repository.VpsSyncState
import com.maxrave.logger.Logger
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.IO
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

private const val TAG = "VpsSync"
private const val AUTO_SYNC_DEBOUNCE_MS = 3_000L
private const val AUTO_SYNC_POLL_MS = 45_000L

@OptIn(FlowPreview::class)
internal class VpsSyncRepositoryImpl(
    private val dataStore: DataStoreManager,
    private val localDataSource: LocalDataSource,
    private val commonRepository: CommonRepository,
    private val syncDao: SyncDao,
    private val syncPrefs: SyncPrefs,
    private val syncRecorder: SyncChangeRecorder,
) : VpsSyncRepository {
    private val client = VpsSyncClient()
    private val loginSyncStore = LoginSyncStore(dataStore, localDataSource, commonRepository)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val syncMutex = Mutex()

    private val _state = MutableStateFlow(VpsSyncState())
    override val state: StateFlow<VpsSyncState> = _state.asStateFlow()

    private var trimProvider: () -> Map<Long, List<PlaylistTrimWire>> = { emptyMap() }
    private var trimConsumer: (Map<Long, List<PlaylistTrimWire>>) -> Unit = {}
    private var snapshotSyncedThisSession = false

    init {
        scope.launch {
            val url = dataStore.vpsServerUrl.first()
            val email = dataStore.vpsUserEmail.first()
            val token = dataStore.vpsAccessToken.first()
            val lastAt = dataStore.vpsLastSyncAt.first()
            val lastSeq = dataStore.vpsLastSyncSeqId.first()
            val signedIn = token.isNotBlank() && email.isNotBlank()
            syncRecorder.cloudSyncActive = signedIn
            _state.value =
                VpsSyncState(
                    serverUrl = url,
                    userEmail = email,
                    isSignedIn = signedIn,
                    lastSyncAt = lastAt,
                    lastSyncSeqId = lastSeq,
                )
            if (signedIn) {
                runAutoSync()
            }
        }

        // Auto-sync whenever local likes, follows, playlists, or plays change
        scope.launch {
            syncRecorder.cloudChangeEvents
                .debounce(AUTO_SYNC_DEBOUNCE_MS)
                .collect {
                    if (_state.value.isSignedIn) {
                        runAutoSync()
                    }
                }
        }

        // Periodic background pull so changes from other devices arrive automatically
        scope.launch {
            while (true) {
                delay(AUTO_SYNC_POLL_MS)
                if (_state.value.isSignedIn && !_state.value.isSyncing) {
                    runAutoSync()
                }
            }
        }
    }

    override fun registerTrimSyncBridge(
        provider: () -> Map<Long, List<PlaylistTrimWire>>,
        consumer: (Map<Long, List<PlaylistTrimWire>>) -> Unit,
    ) {
        trimProvider = provider
        trimConsumer = consumer
    }

    private suspend fun runAutoSync() {
        syncNow(trimProvider()).onSuccess { res ->
            if (res.trimsByPlaylistId.isNotEmpty()) {
                trimConsumer(res.trimsByPlaylistId)
            }
        }
    }

    override suspend fun setServerUrl(url: String) {
        val cleaned = url.trim().trimEnd('/')
        dataStore.setVpsServerUrl(cleaned)
        _state.update { it.copy(serverUrl = cleaned, lastError = null) }
    }

    override suspend fun register(
        email: String,
        password: String,
    ): Result<Unit> = authenticate(email = email, password = password, isRegister = true)

    override suspend fun login(
        email: String,
        password: String,
    ): Result<Unit> = authenticate(email = email, password = password, isRegister = false)

    override suspend fun changePassword(
        currentPassword: String,
        newPassword: String,
    ): Result<String> =
        withContext(Dispatchers.IO) {
            runCatching {
                val url = requireServerUrl()
                val resp =
                    withTokenRetry(url) { token ->
                        client.changePassword(url, token, currentPassword, newPassword)
                    }
                _state.update { it.copy(lastError = null) }
                resp.message
            }.onFailure { err ->
                _state.update { it.copy(lastError = err.message ?: "Failed to change password") }
            }
        }

    override suspend fun changeEmail(
        currentPassword: String,
        newEmail: String,
    ): Result<Unit> =
        withContext(Dispatchers.IO) {
            runCatching {
                val url = requireServerUrl()
                val resp =
                    withTokenRetry(url) { token ->
                        client.changeEmail(url, token, currentPassword, newEmail.trim())
                    }
                saveAuth(resp)
            }.onFailure { err ->
                _state.update { it.copy(lastError = err.message ?: "Failed to change email") }
            }
        }

    override suspend fun forgotPassword(email: String): Result<String> =
        withContext(Dispatchers.IO) {
            runCatching {
                val url = requireServerUrl()
                client.forgotPassword(url, email.trim()).message
            }.onFailure { err ->
                _state.update { it.copy(lastError = err.message ?: "Failed to request reset") }
            }
        }

    override suspend fun resetPassword(
        email: String,
        code: String,
        newPassword: String,
    ): Result<String> =
        withContext(Dispatchers.IO) {
            runCatching {
                val url = requireServerUrl()
                client.resetPassword(url, email.trim(), code.trim(), newPassword).message
            }.onFailure { err ->
                _state.update { it.copy(lastError = err.message ?: "Failed to reset password") }
            }
        }

    private suspend fun authenticate(
        email: String,
        password: String,
        isRegister: Boolean,
    ): Result<Unit> =
        withContext(Dispatchers.IO) {
            runCatching {
                val url = requireServerUrl()
                val resp =
                    if (isRegister) {
                        client.register(url, email.trim(), password)
                    } else {
                        client.login(url, email.trim(), password)
                    }
                saveAuth(resp)
            }.onFailure { err ->
                Logger.e(TAG, "Auth failed", err)
                _state.update { it.copy(lastError = err.message ?: "Authentication failed") }
            }
        }

    override suspend fun signOut() {
        withContext(Dispatchers.IO) {
            syncRecorder.cloudSyncActive = false
            dataStore.setVpsAccessToken("")
            dataStore.setVpsRefreshToken("")
            dataStore.setVpsUserEmail("")
            dataStore.setVpsLastSyncSeqId(0L)
            dataStore.setVpsLastSyncAt(0L)
            _state.update {
                it.copy(
                    userEmail = "",
                    isSignedIn = false,
                    lastSyncAt = 0L,
                    lastSyncSeqId = 0L,
                    lastError = null,
                )
            }
        }
    }

    override suspend fun checkHealth(): Result<Unit> =
        withContext(Dispatchers.IO) {
            runCatching {
                client.health(requireServerUrl())
            }
        }

    override suspend fun forceResyncAll(
        trimsByPlaylistId: Map<Long, List<PlaylistTrimWire>>,
    ): Result<VpsSyncResult> {
        dataStore.setVpsLastSyncSeqId(0L)
        return syncNow(trimsByPlaylistId)
    }

    override suspend fun syncNow(
        trimsByPlaylistId: Map<Long, List<PlaylistTrimWire>>,
    ): Result<VpsSyncResult> =
        withContext(Dispatchers.IO) {
            syncMutex.withLock {
                _state.update { it.copy(isSyncing = true, lastError = null) }
                runCatching {
                    val url = requireServerUrl()
                    val deviceId = syncPrefs.deviceId()
                    val sinceSeq = dataStore.vpsLastSyncSeqId.first()

                    // 1. Sync linked accounts (LoginBundle encrypted at rest on VPS)
                    val restoredServicesCount = syncLoginBundle(url)

                    // 2. On first sync (sinceSeq == 0L), pull remote state first so a fresh
                    //    device receives playlists, songs, likes, follows, and history before pushing.
                    var initialPullResp: VpsLibrarySyncPullResponse? = null
                    val initialRestoredTrims =
                        if (sinceSeq == 0L) {
                            val pulled =
                                withTokenRetry(url) { token ->
                                    client.pullLibrary(serverUrl = url, accessToken = token, since = 0L)
                                }
                            initialPullResp = pulled
                            applyPullResponse(pulled, deviceId)
                        } else {
                            emptyMap()
                        }

                    // 3. Build local playlists + per-playlist trims + changes + entity refs + events
                    val localPlaylists = syncDao.localPlaylists()
                    val playlistDtos =
                        localPlaylists.map { pl ->
                            val syncId =
                                pl.syncId ?: newSyncId().also {
                                    syncDao.setLocalPlaylistSyncId(pl.id, it)
                                }
                            val order = syncDao.playlistOrder(pl.id)
                            val trimsByVideo =
                                trimsByPlaylistId[pl.id].orEmpty().associateBy { it.videoId }
                            val tracks =
                                order.mapIndexed { index, videoId ->
                                    val trim = trimsByVideo[videoId]
                                    VpsPlaylistTrackSyncDto(
                                        videoId = videoId,
                                        position = index,
                                        trimStartMs = trim?.startMs,
                                        trimEndMs = trim?.endMs,
                                        trimMode = trim?.mode,
                                    )
                                }
                            VpsPlaylistSyncDto(
                                syncId = syncId,
                                title = pl.title,
                                thumbnail = pl.thumbnail,
                                tracks = tracks,
                            )
                        }

                    val pendingFromDb = syncDao.pending(500)
                    val snapshotChanges =
                        if (!snapshotSyncedThisSession || sinceSeq == 0L) {
                            SyncSnapshot(syncDao).build(deviceId, includeHistory = true)
                        } else {
                            emptyList()
                        }
                    val changesToPush = (snapshotChanges + pendingFromDb).distinctBy { it.changeId }
                    val changeDtos =
                        changesToPush.map { ch ->
                            VpsSyncChangeDto(
                                syncId = ch.changeId,
                                kind = ch.entity,
                                key = ch.entityKey,
                                op = ch.op,
                                value = ch.value,
                                atMs = ch.changedAt,
                                deviceId = ch.deviceId,
                            )
                        }

                    val songIds =
                        buildSet {
                            playlistDtos.forEach { pl -> pl.tracks.forEach { add(it.videoId) } }
                            changesToPush.filter { it.entity == SyncKind.SONG_LIKE }.forEach { add(it.entityKey) }
                        }
                    val artistIds =
                        changesToPush.filter { it.entity == SyncKind.ARTIST_FOLLOW }.map { it.entityKey }.toSet()
                    val albumIds =
                        changesToPush.filter { it.entity == SyncKind.ALBUM_LIKE }.map { it.entityKey }.toSet()
                    val playlistIds =
                        changesToPush.filter { it.entity == SyncKind.PLAYLIST_LIKE }.map { it.entityKey }.toSet()
                    val podcastIds =
                        changesToPush.filter { it.entity == SyncKind.PODCAST_FAVORITE }.map { it.entityKey }.toSet()
                    val historySyncIds =
                        changesToPush.filter { it.entity == SyncKind.HISTORY }.map { it.entityKey }.distinct()

                    val eventWires =
                        historySyncIds.chunked(200).flatMap { chunk ->
                            syncDao.eventsBySyncId(chunk).mapNotNull { row ->
                                val sid = row.syncId ?: return@mapNotNull null
                                EventWire(
                                    syncId = sid,
                                    timestamp = row.timestamp.toStoredMillis(),
                                    videoId = row.videoId,
                                    albumBrowseId = row.albumBrowseId,
                                    durationSecond = row.durationSecond,
                                    listenedSecond = row.listenedSecond,
                                    artists = syncDao.eventArtists(row.eventId),
                                    device = row.deviceId ?: deviceId,
                                )
                            }
                        }
                    val allSongIds = (songIds + eventWires.map { it.videoId }).toList()
                    val songRefs =
                        allSongIds.chunked(200).flatMap { chunk ->
                            syncDao.songs(chunk).map { it.toRef() }
                        }
                    val artistRefs =
                        artistIds.toList().chunked(200).flatMap { chunk ->
                            syncDao.artists(chunk).map { it.toRef() }
                        }
                    val albumRefs =
                        albumIds.toList().chunked(200).flatMap { chunk ->
                            syncDao.albums(chunk).map { it.toRef() }
                        }
                    val playlistRefs =
                        playlistIds.toList().chunked(200).flatMap { chunk ->
                            syncDao.playlists(chunk).map { it.toRef() }
                        }
                    val podcastRefs =
                        podcastIds.toList().chunked(200).flatMap { chunk ->
                            syncDao.podcasts(chunk).map { it.toRef() }
                        }

                    val pushResp =
                        withTokenRetry(url) { token ->
                            client.pushLibrary(
                                serverUrl = url,
                                accessToken = token,
                                payload =
                                    VpsLibrarySyncPushRequest(
                                        deviceId = deviceId,
                                        changes = changeDtos,
                                        playlists = playlistDtos,
                                        songRefs = songRefs,
                                        artistRefs = artistRefs,
                                        albumRefs = albumRefs,
                                        playlistRefs = playlistRefs,
                                        podcastRefs = podcastRefs,
                                        events = eventWires,
                                    ),
                            )
                        }

                    if (pendingFromDb.isNotEmpty()) {
                        syncDao.markSent(pendingFromDb.map { it.changeId }, pushResp.latestSeqId)
                    }

                    // 4. Pull remote updates (unless already pulled on initial sync)
                    val pullResp =
                        if (sinceSeq == 0L && initialPullResp != null) {
                            initialPullResp
                        } else {
                            withTokenRetry(url) { token ->
                                client.pullLibrary(serverUrl = url, accessToken = token, since = sinceSeq)
                            }
                        }

                    val restoredTrims =
                        if (sinceSeq == 0L && initialPullResp != null) {
                            initialRestoredTrims
                        } else {
                            applyPullResponse(pullResp, deviceId)
                        }

                    val latestSeq = maxOf(pushResp.latestSeqId, pullResp.latestSeqId)
                    val syncedAt = nowMillis()
                    snapshotSyncedThisSession = true
                    dataStore.setVpsLastSyncSeqId(latestSeq)
                    dataStore.setVpsLastSyncAt(syncedAt)
                    _state.update {
                        it.copy(
                            isSyncing = false,
                            lastSyncAt = syncedAt,
                            lastSyncSeqId = latestSeq,
                            lastError = null,
                        )
                    }
                    VpsSyncResult(
                        trimsByPlaylistId = restoredTrims,
                        syncedPlaylistsCount = pullResp.playlists.size,
                        restoredServicesCount = restoredServicesCount,
                    )
                }.onFailure { err ->
                    Logger.e(TAG, "Sync failed", err)
                    _state.update {
                        it.copy(
                            isSyncing = false,
                            lastError = err.message ?: "Sync failed",
                        )
                    }
                }
            }
        }

    private suspend fun applyPullResponse(
        pullResp: VpsLibrarySyncPullResponse,
        ownDeviceId: String,
    ): Map<Long, List<PlaylistTrimWire>> =
        withContext(SyncApplying) {
            pullResp.songRefs.forEach { syncDao.insertSongIfMissing(it.toEntity()) }
            pullResp.artistRefs.forEach { syncDao.insertArtistIfMissing(it.toEntity()) }
            pullResp.albumRefs.forEach { syncDao.insertAlbumIfMissing(it.toEntity()) }
            pullResp.playlistRefs.forEach { syncDao.insertPlaylistIfMissing(it.toEntity()) }
            pullResp.podcastRefs.forEach { syncDao.insertPodcastIfMissing(it.toEntity()) }
            pullResp.events.forEach { ev ->
                if (syncDao.eventCount(ev.syncId) == 0) {
                    syncDao.insertEventWithArtists(
                        PlaybackEventEntity(
                            timestamp = ev.timestamp.storedMillisToDateTime(),
                            videoId = ev.videoId,
                            albumBrowseId = ev.albumBrowseId,
                            durationSecond = ev.durationSecond,
                            listenedSecond = ev.listenedSecond,
                            syncId = ev.syncId,
                            deviceId = ev.device.takeUnless { it == ownDeviceId },
                        ),
                        ev.artists,
                    )
                }
            }
            applyPulledChanges(pullResp.changes)
            applyPulledPlaylists(pullResp.playlists)
        }

    private suspend fun syncLoginBundle(url: String): Int {
        val localServices = loginSyncStore.signedIn().toSet()
        if (localServices.isNotEmpty()) {
            val localBundle = loginSyncStore.bundle(localServices)
            withTokenRetry(url) { token ->
                client.putAccountBundle(url, token, localBundle)
            }
        }
        val remoteEnvelope =
            withTokenRetry(url) { token ->
                client.getAccountBundle(url, token)
            }
        val remoteBundle = remoteEnvelope.bundle ?: return 0
        val missingServices =
            remoteBundle.services().filter { it !in localServices }.toSet()
        if (missingServices.isEmpty()) return 0

        val filteredBundle =
            remoteBundle.copy(
                youtube = if (LoginSyncService.YOUTUBE in missingServices) remoteBundle.youtube else null,
                spotifySpDc = if (LoginSyncService.SPOTIFY in missingServices) remoteBundle.spotifySpDc else null,
                lastfm = if (LoginSyncService.LASTFM in missingServices) remoteBundle.lastfm else null,
            )
        return loginSyncStore.restore(filteredBundle).size
    }

    private suspend fun applyPulledChanges(changes: List<VpsSyncChangeDto>) {
        for (ch in changes) {
            val on = ch.op == SyncOp.UPSERT || ch.op == SyncOp.ADD || (ch.op == SyncOp.SET && ch.value == ON)
            val at = ch.atMs.takeIf { it > 0L }?.millisToWall()
            when (ch.kind) {
                SyncKind.SONG_LIKE -> syncDao.setSongLiked(ch.key, on, at)
                SyncKind.ARTIST_FOLLOW -> syncDao.setArtistFollowed(ch.key, on, at)
                SyncKind.ALBUM_LIKE -> syncDao.setAlbumLiked(ch.key, on, at)
                SyncKind.PLAYLIST_LIKE -> syncDao.setPlaylistLiked(ch.key, on, at)
                SyncKind.PODCAST_FAVORITE -> syncDao.setPodcastFavorite(ch.key, on, at)
            }
        }
    }

    private suspend fun applyPulledPlaylists(
        playlists: List<VpsPlaylistSyncDto>,
    ): Map<Long, List<PlaylistTrimWire>> {
        val restoredTrims = mutableMapOf<Long, List<PlaylistTrimWire>>()
        for (remote in playlists) {
            if (remote.deletedAt != null) continue
            val existing = syncDao.localPlaylistBySyncId(remote.syncId)
            val localId =
                if (existing != null) {
                    syncDao.setLocalPlaylistMeta(existing.id, remote.title, remote.thumbnail)
                    existing.id
                } else {
                    localDataSource.insertLocalPlaylist(
                        LocalPlaylistEntity(
                            title = remote.title,
                            thumbnail = remote.thumbnail,
                            inLibrary = now(),
                            syncId = remote.syncId,
                        ),
                    )
                }

            val existingOrder = syncDao.playlistOrder(localId).toSet()
            remote.tracks.sortedBy { it.position }.forEach { tr ->
                if (tr.videoId !in existingOrder) {
                    localDataSource.insertPairSongLocalPlaylist(
                        PairSongLocalPlaylist(
                            playlistId = localId,
                            songId = tr.videoId,
                            position = tr.position,
                            inPlaylist = now(),
                        ),
                    )
                } else {
                    syncDao.setPosition(localId, tr.videoId, tr.position)
                }
            }

            val trims =
                remote.tracks.mapNotNull { tr ->
                    val start = tr.trimStartMs ?: return@mapNotNull null
                    val end = tr.trimEndMs ?: return@mapNotNull null
                    val mode = tr.trimMode ?: "KEEP_SEGMENT"
                    PlaylistTrimWire(
                        videoId = tr.videoId,
                        startMs = start,
                        endMs = end,
                        mode = mode,
                    )
                }
            if (trims.isNotEmpty()) {
                restoredTrims[localId] = trims
            }
        }
        return restoredTrims
    }

    private suspend fun <T> withTokenRetry(
        url: String,
        block: suspend (accessToken: String) -> T,
    ): T {
        val token = dataStore.vpsAccessToken.first()
        if (token.isBlank()) throw IllegalStateException("Not signed in to Melodia Cloud Sync")
        return try {
            block(token)
        } catch (e: VpsHttpException) {
            if (e.statusCode != 401) throw e
            val refreshToken = dataStore.vpsRefreshToken.first()
            if (refreshToken.isBlank()) throw e
            val refreshed = client.refresh(url, refreshToken)
            saveAuth(refreshed)
            block(refreshed.accessToken)
        }
    }

    private suspend fun saveAuth(resp: VpsAuthResponse) {
        syncRecorder.cloudSyncActive = true
        dataStore.setVpsAccessToken(resp.accessToken)
        dataStore.setVpsRefreshToken(resp.refreshToken)
        dataStore.setVpsUserEmail(resp.user.email)
        _state.update {
            it.copy(
                userEmail = resp.user.email,
                isSignedIn = true,
                lastError = null,
            )
        }
    }

    private suspend fun requireServerUrl(): String {
        val url = dataStore.vpsServerUrl.first().trim().trimEnd('/')
        if (url.isBlank()) {
            throw IllegalStateException("Set your Melodia VPS server URL first")
        }
        return url
    }
}
