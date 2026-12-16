package com.maxrave.data.vpssync

import com.maxrave.data.librarysync.AlbumRef
import com.maxrave.data.librarysync.ArtistRef
import com.maxrave.data.librarysync.EventWire
import com.maxrave.data.librarysync.PlaylistRef
import com.maxrave.data.librarysync.PodcastRef
import com.maxrave.data.librarysync.SongRef
import com.maxrave.data.loginsync.LoginBundle
import com.maxrave.ktorext.getEngine
import io.ktor.client.HttpClient
import io.ktor.client.call.body
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.parameter
import io.ktor.client.request.post
import io.ktor.client.request.put
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.contentType
import io.ktor.http.isSuccess
import io.ktor.serialization.kotlinx.json.json
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

internal val vpsSyncJson =
    Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

@Serializable
internal data class VpsAuthRequest(
    val email: String,
    val password: String,
)

@Serializable
internal data class VpsRefreshRequest(
    @SerialName("refresh_token") val refreshToken: String,
)

@Serializable
internal data class VpsChangePasswordRequest(
    @SerialName("current_password") val currentPassword: String,
    @SerialName("new_password") val newPassword: String,
)

@Serializable
internal data class VpsChangeEmailRequest(
    @SerialName("current_password") val currentPassword: String,
    @SerialName("new_email") val newEmail: String,
)

@Serializable
internal data class VpsForgotPasswordRequest(
    val email: String,
)

@Serializable
internal data class VpsResetPasswordRequest(
    val email: String,
    val code: String,
    @SerialName("new_password") val newPassword: String,
)

@Serializable
internal data class VpsMessageResponse(
    val message: String,
    @SerialName("email_sent") val emailSent: Boolean? = null,
)

@Serializable
internal data class VpsUserDto(
    val id: String,
    val email: String,
)

@Serializable
internal data class VpsAuthResponse(
    @SerialName("access_token") val accessToken: String,
    @SerialName("refresh_token") val refreshToken: String,
    @SerialName("token_type") val tokenType: String = "bearer",
    val user: VpsUserDto,
)

@Serializable
internal data class VpsLoginBundleEnvelope(
    val bundle: LoginBundle? = null,
    @SerialName("updated_at") val updatedAt: String? = null,
)

@Serializable
internal data class VpsLoginBundleUpsertRequest(
    val bundle: LoginBundle,
)

@Serializable
internal data class VpsPlaylistTrackSyncDto(
    @SerialName("video_id") val videoId: String,
    val position: Int,
    @SerialName("trim_start_ms") val trimStartMs: Long? = null,
    @SerialName("trim_end_ms") val trimEndMs: Long? = null,
    @SerialName("trim_mode") val trimMode: String? = null,
)

@Serializable
internal data class VpsPlaylistSyncDto(
    @SerialName("sync_id") val syncId: String,
    val title: String,
    val thumbnail: String? = null,
    @SerialName("in_library_at") val inLibraryAt: String? = null,
    @SerialName("deleted_at") val deletedAt: String? = null,
    val tracks: List<VpsPlaylistTrackSyncDto> = emptyList(),
    @SerialName("tracks_included") val tracksIncluded: Boolean? = true,
)

@Serializable
internal data class VpsSyncChangeDto(
    @SerialName("seq_id") val seqId: Long? = null,
    @SerialName("sync_id") val syncId: String,
    val kind: String,
    val key: String,
    val op: String,
    val value: String? = null,
    @SerialName("at_ms") val atMs: Long,
    @SerialName("device_id") val deviceId: String,
)

@Serializable
internal data class VpsLibrarySyncPushRequest(
    @SerialName("device_id") val deviceId: String,
    val changes: List<VpsSyncChangeDto> = emptyList(),
    val playlists: List<VpsPlaylistSyncDto> = emptyList(),
    @SerialName("song_refs") val songRefs: List<SongRef> = emptyList(),
    @SerialName("artist_refs") val artistRefs: List<ArtistRef> = emptyList(),
    @SerialName("album_refs") val albumRefs: List<AlbumRef> = emptyList(),
    @SerialName("playlist_refs") val playlistRefs: List<PlaylistRef> = emptyList(),
    @SerialName("podcast_refs") val podcastRefs: List<PodcastRef> = emptyList(),
    val events: List<EventWire> = emptyList(),
)

@Serializable
internal data class VpsLibrarySyncPushResponse(
    @SerialName("latest_seq_id") val latestSeqId: Long,
    @SerialName("accepted_changes") val acceptedChanges: Int,
    @SerialName("upserted_playlists") val upsertedPlaylists: Int,
)

@Serializable
internal data class VpsLibrarySyncPullResponse(
    @SerialName("latest_seq_id") val latestSeqId: Long,
    @SerialName("has_more") val hasMore: Boolean = false,
    @SerialName("server_time_ms") val serverTimeMs: Long = 0L,
    val changes: List<VpsSyncChangeDto> = emptyList(),
    val playlists: List<VpsPlaylistSyncDto> = emptyList(),
    @SerialName("song_refs") val songRefs: List<SongRef> = emptyList(),
    @SerialName("artist_refs") val artistRefs: List<ArtistRef> = emptyList(),
    @SerialName("album_refs") val albumRefs: List<AlbumRef> = emptyList(),
    @SerialName("playlist_refs") val playlistRefs: List<PlaylistRef> = emptyList(),
    @SerialName("podcast_refs") val podcastRefs: List<PodcastRef> = emptyList(),
    val events: List<EventWire> = emptyList(),
)

internal class VpsHttpException(
    val statusCode: Int,
    override val message: String,
) : Exception(message)

internal class VpsSyncClient {
    private val client =
        HttpClient(getEngine()) {
            install(ContentNegotiation) {
                json(vpsSyncJson)
            }
            install(HttpTimeout) {
                requestTimeoutMillis = 20_000
                connectTimeoutMillis = 10_000
            }
        }

    private fun base(url: String): String = url.trim().trimEnd('/')

    suspend fun health(serverUrl: String) {
        val resp = client.get("${base(serverUrl)}/health")
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, "Health check failed (${resp.status.value})")
        }
    }

    suspend fun register(
        serverUrl: String,
        email: String,
        password: String,
    ): VpsAuthResponse {
        val resp =
            client.post("${base(serverUrl)}/api/v1/auth/register") {
                contentType(ContentType.Application.Json)
                setBody(VpsAuthRequest(email = email, password = password))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun login(
        serverUrl: String,
        email: String,
        password: String,
    ): VpsAuthResponse {
        val resp =
            client.post("${base(serverUrl)}/api/v1/auth/login") {
                contentType(ContentType.Application.Json)
                setBody(VpsAuthRequest(email = email, password = password))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun refresh(
        serverUrl: String,
        refreshToken: String,
    ): VpsAuthResponse {
        val resp =
            client.post("${base(serverUrl)}/api/v1/auth/refresh") {
                contentType(ContentType.Application.Json)
                setBody(VpsRefreshRequest(refreshToken = refreshToken))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun changePassword(
        serverUrl: String,
        accessToken: String,
        currentPassword: String,
        newPassword: String,
    ): VpsMessageResponse {
        val resp =
            client.post("${base(serverUrl)}/api/v1/auth/change-password") {
                header(HttpHeaders.Authorization, "Bearer $accessToken")
                contentType(ContentType.Application.Json)
                setBody(VpsChangePasswordRequest(currentPassword, newPassword))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun changeEmail(
        serverUrl: String,
        accessToken: String,
        currentPassword: String,
        newEmail: String,
    ): VpsAuthResponse {
        val resp =
            client.post("${base(serverUrl)}/api/v1/auth/change-email") {
                header(HttpHeaders.Authorization, "Bearer $accessToken")
                contentType(ContentType.Application.Json)
                setBody(VpsChangeEmailRequest(currentPassword, newEmail))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun forgotPassword(
        serverUrl: String,
        email: String,
    ): VpsMessageResponse {
        val resp =
            client.post("${base(serverUrl)}/api/v1/auth/forgot-password") {
                contentType(ContentType.Application.Json)
                setBody(VpsForgotPasswordRequest(email))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun resetPassword(
        serverUrl: String,
        email: String,
        code: String,
        newPassword: String,
    ): VpsMessageResponse {
        val resp =
            client.post("${base(serverUrl)}/api/v1/auth/reset-password") {
                contentType(ContentType.Application.Json)
                setBody(VpsResetPasswordRequest(email, code, newPassword))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun getAccountBundle(
        serverUrl: String,
        accessToken: String,
    ): VpsLoginBundleEnvelope {
        val resp =
            client.get("${base(serverUrl)}/api/v1/account/bundle") {
                header(HttpHeaders.Authorization, "Bearer $accessToken")
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun putAccountBundle(
        serverUrl: String,
        accessToken: String,
        bundle: LoginBundle,
    ): VpsLoginBundleEnvelope {
        val resp =
            client.put("${base(serverUrl)}/api/v1/account/bundle") {
                header(HttpHeaders.Authorization, "Bearer $accessToken")
                contentType(ContentType.Application.Json)
                setBody(VpsLoginBundleUpsertRequest(bundle = bundle))
            }
        if (!resp.status.isSuccess()) {
            throw VpsHttpException(resp.status.value, resp.bodyAsText())
        }
        return resp.body()
    }

    suspend fun pushLibrary(
        serverUrl: String,
        accessToken: String,
        payload: VpsLibrarySyncPushRequest,
        syncId: String = "",
    ): VpsLibrarySyncPushResponse {
        val encoded = vpsSyncJson.encodeToString(VpsLibrarySyncPushRequest.serializer(), payload)
        VpsSyncTrace.log(
            syncId,
            "push.send",
            "method=POST path=/api/v1/sync/library bodyBytes=${encoded.length} changes=${payload.changes.size} playlists=${payload.playlists.size} songs=${payload.songRefs.size} artists=${payload.artistRefs.size} albums=${payload.albumRefs.size} events=${payload.events.size}",
        )
        val resp =
            client.post("${base(serverUrl)}/api/v1/sync/library") {
                header(HttpHeaders.Authorization, "Bearer $accessToken")
                contentType(ContentType.Application.Json)
                setBody(encoded)
            }
        if (!resp.status.isSuccess()) {
            val errBody = resp.bodyAsText()
            VpsSyncTrace.warn(syncId, "push.ack", "status=${resp.status.value} error=$errBody")
            throw VpsHttpException(resp.status.value, errBody)
        }
        val parsed: VpsLibrarySyncPushResponse = resp.body()
        VpsSyncTrace.log(
            syncId,
            "push.ack",
            "status=${resp.status.value} latestSeq=${parsed.latestSeqId} acceptedChanges=${parsed.acceptedChanges} upsertedPlaylists=${parsed.upsertedPlaylists}",
        )
        return parsed
    }

    suspend fun pullLibrary(
        serverUrl: String,
        accessToken: String,
        since: Long,
        syncId: String = "",
    ): VpsLibrarySyncPullResponse {
        VpsSyncTrace.log(
            syncId,
            "pull.start",
            "method=GET path=/api/v1/sync/library since=$since",
        )
        val resp =
            client.get("${base(serverUrl)}/api/v1/sync/library") {
                header(HttpHeaders.Authorization, "Bearer $accessToken")
                parameter("since", since)
            }
        if (!resp.status.isSuccess()) {
            val errBody = resp.bodyAsText()
            VpsSyncTrace.warn(syncId, "pull.response", "status=${resp.status.value} error=$errBody")
            throw VpsHttpException(resp.status.value, errBody)
        }
        val parsed: VpsLibrarySyncPullResponse = resp.body()
        VpsSyncTrace.log(
            syncId,
            "pull.response",
            "status=${resp.status.value} latestSeq=${parsed.latestSeqId} hasMore=${parsed.hasMore} changes=${parsed.changes.size} playlists=${parsed.playlists.size} songs=${parsed.songRefs.size} artists=${parsed.artistRefs.size} albums=${parsed.albumRefs.size} events=${parsed.events.size}",
        )
        return parsed
    }
}
