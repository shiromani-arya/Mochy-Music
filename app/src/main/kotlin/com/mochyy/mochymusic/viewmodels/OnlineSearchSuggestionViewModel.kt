// OnlineSearchSuggestionViewModel.kt

package com.mochyy.mochymusic.viewmodels

import android.content.Context
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.music.innertube.YouTube
import com.music.innertube.models.YTItem
import com.music.innertube.models.filterExplicit
import com.music.innertube.models.filterVideoSongs
import com.music.innertube.utils.YouTubeUrlParser
import com.mochyy.mochymusic.constants.HideExplicitKey
import com.mochyy.mochymusic.constants.HideVideoSongsKey
import com.mochyy.mochymusic.constants.OfflineModeKey
import com.mochyy.mochymusic.db.MusicDatabase
import com.mochyy.mochymusic.db.entities.SearchHistory
import com.mochyy.mochymusic.utils.dataStore
import com.mochyy.mochymusic.utils.get
import dagger.hilt.android.lifecycle.HiltViewModel
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import javax.inject.Inject

@OptIn(ExperimentalCoroutinesApi::class)
@HiltViewModel
class OnlineSearchSuggestionViewModel
@Inject
constructor(
    @ApplicationContext val context: Context,
    database: MusicDatabase,
) : ViewModel() {
    val query = MutableStateFlow("")
    private val _viewState = MutableStateFlow(SearchSuggestionViewState())
    val viewState = _viewState.asStateFlow()

    init {
        viewModelScope.launch {
            val offlineMode = context.dataStore.data
                .map { it[OfflineModeKey] ?: false }
                .distinctUntilChanged()
            combine(query.map { it.trim() }.distinctUntilChanged(), offlineMode) { text, offline ->
                text to offline
            }
                .flatMapLatest { (query, offline) ->
                    val results = if (query.isEmpty()) {
                        database.searchHistory().map { history ->
                            SearchSuggestionViewState(
                                history = history,
                            )
                        }
                    } else if (query.length < 2) {
                        database.searchHistory(query).map { SearchSuggestionViewState(history = it.take(3)) }
                    } else if (offline) {
                        // offline: the library is all there is to search, shown where YouTube's
                        // top results would be
                        combine(
                            database.searchHistory(query).map { it.take(3) },
                            database.searchSongs(query, OfflinePreviewSize),
                            database.searchAlbums(query, OfflinePreviewSize),
                            database.searchArtists(query, OfflinePreviewSize),
                            database.searchPlaylists(query, OfflinePreviewSize),
                        ) { history, songs, albums, artists, playlists ->
                            SearchSuggestionViewState(
                                history = history,
                                items = com.mochyy.mochymusic.ui.screens.library.searchLibrary(
                                    query, songs, artists, albums, playlists,
                                ),
                            )
                        }
                    } else {
                        combine(database.searchHistory(query), onlineSuggestions(query)) { history, remote ->
                            val recent = history.take(3)
                            remote.copy(
                                history = recent,
                                suggestions = remote.suggestions.filter { suggestion ->
                                    recent.none { it.query == suggestion }
                                },
                            )
                        }
                    }
                    results.map { it.copy(query = query, offline = offline) }
                }.collect {
                    _viewState.value = it
                }
        }
    }

    private fun onlineSuggestions(query: String) = flow {
        emit(SearchSuggestionViewState(isLoading = true))
        val parsedUrl = YouTubeUrlParser.parse(query)
        // Debounce inside flatMapLatest so each edit immediately cancels the old lookup.
        if (parsedUrl == null) delay(SuggestionDebounceMs)
        val result = withTimeoutOrNull(SuggestionTimeoutMs) {
            if (parsedUrl != null) {
                SearchSuggestionViewState(items = listOfNotNull(fetchParsedUrlItem(parsedUrl)), isFromLink = true)
            } else {
                val suggestions = YouTube.searchSuggestions(query).getOrNull()
                SearchSuggestionViewState(
                    suggestions = suggestions?.queries.orEmpty().distinct(),
                    items = suggestions?.recommendedItems.orEmpty()
                        .distinctBy { it.id }
                        .filterExplicit(context.dataStore.get(HideExplicitKey, false))
                        .filterVideoSongs(context.dataStore.get(HideVideoSongsKey, false)),
                )
            }
        }
        emit(result ?: SearchSuggestionViewState())
    }

    private suspend fun fetchParsedUrlItem(parsedUrl: YouTubeUrlParser.ParsedUrl): YTItem? {
        println("[LINK_PARSE_DEBUG] Fetching metadata for: $parsedUrl")
        return try {
            val item = when (parsedUrl) {
                is YouTubeUrlParser.ParsedUrl.Video -> {
                    YouTube.queue(listOf(parsedUrl.id)).getOrNull()?.firstOrNull()
                }

                is YouTubeUrlParser.ParsedUrl.Artist -> {
                    YouTube.artist(parsedUrl.id).getOrNull()?.artist
                }
            }
            println("[LINK_PARSE_DEBUG] Fetch successful: ${item?.id} (${item?.javaClass?.simpleName})")
            item
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            println("[LINK_PARSE_DEBUG] Fetch failed: ${e.message}")
            e.printStackTrace()
            null
        }
    }
}

data class SearchSuggestionViewState(
    val query: String = "",
    val offline: Boolean = false,
    val isLoading: Boolean = false,
    val history: List<SearchHistory> = emptyList(),
    val suggestions: List<String> = emptyList(),
    val items: List<YTItem> = emptyList(),
    val isFromLink: Boolean = false,
)

/** how many of each kind offline search shows */
private const val OfflinePreviewSize = 8
private const val SuggestionDebounceMs = 300L
private const val SuggestionTimeoutMs = 5_000L
