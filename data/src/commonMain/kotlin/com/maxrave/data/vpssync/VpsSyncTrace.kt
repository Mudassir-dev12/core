package com.maxrave.data.vpssync

import com.maxrave.logger.Logger

private const val TRACE_TAG = "VpsSyncTrace"

internal object VpsSyncTrace {
    var debugTraceEnabled: Boolean = true

    fun log(
        syncId: String,
        stage: String,
        details: String,
    ) {
        if (!debugTraceEnabled) return
        Logger.i(TRACE_TAG, "syncId=$syncId stage=$stage $details")
    }

    fun warn(
        syncId: String,
        stage: String,
        details: String,
        error: Throwable? = null,
    ) {
        if (!debugTraceEnabled) return
        if (error != null) {
            Logger.e(TRACE_TAG, "syncId=$syncId stage=$stage $details", error)
        } else {
            Logger.w(TRACE_TAG, "syncId=$syncId stage=$stage $details")
        }
    }
}
