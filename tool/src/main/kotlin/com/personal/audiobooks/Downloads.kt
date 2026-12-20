package com.personal.audiobooks

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch

internal sealed interface DownloadState {
    data class Running(val bytes: Long, val total: Long, val reconnecting: Boolean = false) : DownloadState
    data class Failed(val message: String) : DownloadState
}

/**
 * Downloads books in the background of the tool, one at a time, so they keep
 * going when you leave the "Get books" screen.
 */
internal object Downloads {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val _states = MutableStateFlow<Map<String, DownloadState>>(emptyMap())
    val states: StateFlow<Map<String, DownloadState>> = _states

    private val _finished = MutableStateFlow(0)
    /** Goes up by one each time a book finishes, so screens can refresh. */
    val finished: StateFlow<Int> = _finished

    private val lock = Any()

    fun start(book: Book, library: LocalLibrary, settings: Settings) {
        synchronized(lock) {
            if (_states.value[book.id] is DownloadState.Running) return
            _states.update { it + (book.id to DownloadState.Running(0, book.totalBytes)) }
        }
        scope.launch {
            val result = runCatching {
                val url = settings.serverUrl()
                val key = settings.serverKey()
                var doneBefore = 0L
                book.files.forEachIndexed { index, file ->
                    var failures = 0
                    while (true) {
                        try {
                            ServerClient.downloadFile(
                                url = url,
                                key = key,
                                bookId = book.id,
                                index = index,
                                target = library.audioFile(book, index),
                                expectedBytes = file.bytes,
                                onProgress = { bytes ->
                                    _states.update {
                                        it + (book.id to DownloadState.Running(doneBefore + bytes, book.totalBytes))
                                    }
                                },
                            )
                            break
                        } catch (e: ServerException) {
                            // a dropped connection: wait, then carry on from where it stopped
                            failures++
                            if (!e.retryable || failures > MAX_RETRIES) throw e
                            _states.update { states ->
                                val running = states[book.id] as? DownloadState.Running
                                val bytes = running?.bytes ?: doneBefore
                                states + (book.id to DownloadState.Running(bytes, book.totalBytes, reconnecting = true))
                            }
                            delay(retryDelayMs(failures))
                        }
                    }
                    doneBefore += file.bytes
                }
                library.markComplete(book)
            }
            result.onSuccess {
                _states.update { it - book.id }
                _finished.update { it + 1 }
            }.onFailure { e ->
                _states.update {
                    it + (book.id to DownloadState.Failed(e.message ?: "Download failed."))
                }
            }
        }
    }

    /** Tries this many times in a row before giving up and showing the error. */
    private const val MAX_RETRIES = 30

    /** 5 s, 10 s, 20 s, then once a minute. */
    private fun retryDelayMs(failures: Int): Long = when (failures) {
        1 -> 5_000L
        2 -> 10_000L
        3 -> 20_000L
        else -> 60_000L
    }

    fun clearFailure(bookId: String) {
        _states.update { if (it[bookId] is DownloadState.Failed) it - bookId else it }
    }
}
