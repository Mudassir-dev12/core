package com.maxrave.domain.repository

import kotlinx.coroutines.flow.StateFlow
import kotlinx.serialization.Serializable

data class VpsSyncState(
    val serverUrl: String = "",
    val userEmail: String = "",
    val isSignedIn: Boolean = false,
    val isSyncing: Boolean = false,
    val lastSyncAt: Long = 0L,
    val lastSyncSeqId: Long = 0L,
    val lastError: String? = null,
)

@Serializable
data class PlaylistTrimWire(
    val videoId: String,
    val startMs: Long,
    val endMs: Long,
    val mode: String = "KEEP_SEGMENT",
)

data class VpsSyncResult(
    val trimsByPlaylistId: Map<Long, List<PlaylistTrimWire>>,
    val syncedPlaylistsCount: Int,
    val restoredServicesCount: Int,
)

interface VpsSyncRepository {
    val state: StateFlow<VpsSyncState>

    suspend fun setServerUrl(url: String)

    suspend fun register(email: String, password: String): Result<Unit>

    suspend fun login(email: String, password: String): Result<Unit>

    suspend fun changePassword(
        currentPassword: String,
        newPassword: String,
    ): Result<String>

    suspend fun changeEmail(
        currentPassword: String,
        newEmail: String,
    ): Result<Unit>

    suspend fun forgotPassword(email: String): Result<String>

    suspend fun resetPassword(
        email: String,
        code: String,
        newPassword: String,
    ): Result<String>

    suspend fun signOut()

    suspend fun checkHealth(): Result<Unit>

    /**
     * Registers callbacks so background auto-sync can read and merge per-playlist song trims.
     */
    fun registerTrimSyncBridge(
        provider: () -> Map<Long, List<PlaylistTrimWire>>,
        consumer: (Map<Long, List<PlaylistTrimWire>>) -> Unit,
    )

    /**
     * Pushes local playlists, per-playlist trims, pending sync changes, and linked LoginBundle
     * to the Melodia VPS, then pulls remote updates and returns restored trims keyed by local playlist id.
     */
    suspend fun syncNow(
        trimsByPlaylistId: Map<Long, List<PlaylistTrimWire>>,
    ): Result<VpsSyncResult>

    /**
     * Resets the incremental cursor to 0 and performs a full re-pull + merge (self-heal).
     */
    suspend fun forceResyncAll(
        trimsByPlaylistId: Map<Long, List<PlaylistTrimWire>>,
    ): Result<VpsSyncResult>
}
