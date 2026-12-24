package com.musicbox.app.net

import com.musicbox.app.data.Names
import com.musicbox.app.play.PlayerHub
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

/** Пісня зі списку «Чарти». У бібліотеку не записується, доки користувач її не завантажить. */
data class ChartSong(
    val videoId: String,
    val artist: String,
    val title: String,
    val channel: String,
    val durationSec: Long,
) {
    val label: String get() = if (artist.isNotBlank()) "$artist — $title" else title
}

/** Один «острівець»: плейлист YouTube з його піснями. */
data class ChartList(val id: String, val title: String, val songs: List<ChartSong>)

data class ChartsState(
    val query: String = "",
    val lists: List<ChartList> = emptyList(),
    val loading: Boolean = false,
    val error: Boolean = false,
    val end: Boolean = false,
    val generation: Int = 0,   // новий запит — нове покоління списку
) {
    /** Усі показані пісні підряд — черга плеєра. */
    val songs: List<ChartSong> = lists.flatMap { it.songs }
}

/** «Чарти»: живуть, поки живе застосунок, тож після повернення на екран не вантажаться заново. */
object Charts {
    private const val LISTS_PER_LOAD = 2
    private const val SONGS_PER_LIST = 50
    private const val MIN_SONGS = 5          // менше унікальних пісень — плейлист пропускаємо
    private const val SEARCH_STEP = 10       // плейлистів з одного запиту за раз
    private const val MAX_SEARCH_PAGES = 5
    private const val MAX_TRIES = 8          // плейлистів за одну порцію

    val state = MutableStateFlow(ChartsState())

    /** videoId пісень, які не вдалося відтворити онлайн (рядок стає червоним). */
    val unavailable = MutableStateFlow<Set<String>>(emptySet())

    private class Session(val query: String) {
        var variants: List<String>? = null
        var page = 0
        val candidates = ArrayDeque<Pair<String, String>>()
        val listIds = HashSet<String>()
        val listNames = HashSet<String>()
        val songIds = HashSet<String>()
        val songNames = HashMap<String, MutableList<Long>>()

        /** Пісні плейлиста без тих, що вже показані (те саме відео або та сама пісня з іншого). */
        fun unique(entries: List<Entry>): List<ChartSong> {
            val out = ArrayList<ChartSong>()
            for (e in entries) {
                if (e.durationSec !in 30L..600L) continue   // мікси, Shorts, видалені відео
                if (!songIds.add(e.id)) continue
                val song = parse(e)
                val durations = songNames.getOrPut(key(song.artist + " " + song.title)) { ArrayList() }
                if (durations.any { kotlin.math.abs(it - e.durationSec) <= 5 }) continue
                durations.add(e.durationSec)
                out.add(song)
            }
            return out
        }
    }

    private fun key(s: String) = s.lowercase().replace(NON_WORD, " ").trim()

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private var session = Session("")
    private var job: Job? = null
    private var started = false

    fun open() {
        if (!started) load("")
    }

    /** Новий запит; порожній — добірки популярного. */
    fun load(query: String) {
        started = true
        job?.cancel()
        job = null
        session = Session(query.trim())
        state.value = ChartsState(query = session.query, generation = state.value.generation + 1)
        unavailable.value = emptySet()
        loadMore()
    }

    private suspend fun variantsOf(query: String): List<String> {
        if (query.isEmpty()) {
            val year = java.util.Calendar.getInstance().get(java.util.Calendar.YEAR)
            return listOf("популярні пісні $year", "популярные песни $year", "top songs $year")
        }
        // Gemini недоступний — шукаємо лише те, що написано
        val translated = withContext(Dispatchers.IO) {
            try { Gemini.translateQuery(query) } catch (e: Exception) { emptyList<String>() }
        }
        return (listOf(query) + translated).distinctBy { key(it) }
    }

    /** Наступна сторінка пошуку всіма мовами одночасно; результати чергуються. */
    private suspend fun search(s: Session) {
        val variants = s.variants ?: variantsOf(s.query).also { s.variants = it }
        val start = s.page * SEARCH_STEP + 1
        val end = start + SEARCH_STEP - 1
        val results = coroutineScope {
            variants.map { q -> async(Dispatchers.IO) { runCatching { Engine.findPlaylists(q, start, end) } } }.map { it.await() }
        }
        if (results.all { it.isFailure }) throw IllegalStateException("search")
        s.page += 1
        val found = results.map { it.getOrDefault(emptyList()) }
        for (i in 0 until SEARCH_STEP) {
            for (list in found) {
                val c = list.getOrNull(i) ?: continue
                if (s.listIds.add(c.first) && s.listNames.add(key(c.second).ifEmpty { c.second })) s.candidates.addLast(c)
            }
        }
    }

    fun loadMore() {
        if (job?.isActive == true || state.value.end) return
        val s = session
        val generation = state.value.generation
        state.update { it.copy(loading = true, error = false) }
        job = scope.launch {
            var added = 0
            var failed = false
            try {
                awaitEngine()
                var tries = 0
                while (added < LISTS_PER_LOAD && tries < MAX_TRIES) {
                    if (s.candidates.isEmpty()) {
                        if (s.page >= MAX_SEARCH_PAGES) break
                        search(s)
                        if (s.candidates.isEmpty()) { s.page = MAX_SEARCH_PAGES; break }
                    }
                    val (id, title) = s.candidates.removeFirst()
                    tries += 1
                    val entries = try {
                        withContext(Dispatchers.IO) { Engine.playlistSongs(id, SONGS_PER_LIST) }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Throwable) {
                        failed = true
                        continue
                    }
                    val songs = s.unique(entries)
                    if (songs.size < MIN_SONGS) continue
                    added += 1
                    state.update { it.copy(lists = it.lists + ChartList(id, title, songs)) }   // острівець з'являється одразу
                    PlayerHub.appendCharts(songs, generation)
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                failed = true
            }
            state.update {
                it.copy(
                    loading = false,
                    error = failed && added == 0,
                    end = !failed && s.candidates.isEmpty() && s.page >= MAX_SEARCH_PAGES,
                )
            }
        }
    }

    private suspend fun awaitEngine() {
        var waited = 0
        while (Engine.status.value == EngineStatus.STARTING && waited < 180) {
            delay(500)
            waited += 1
        }
        if (Engine.status.value != EngineStatus.READY) throw IllegalStateException("engine")
    }

    // ---------------------------------------------------------------- «Виконавець — Назва»

    private val NON_WORD = Regex("[^\\p{L}\\p{N}]+")

    /** Службові дужки: (Official Video), [Lyrics], (Прем'єра кліпу), [4K]… */
    private val BRACKETS = Regex(
        "\\s*[\\(\\[【][^\\(\\)\\[\\]【】]*(official|video|audio|lyric|visuali[sz]er|премʼєра|прем'єра|прем’єра|премьера|кліп|клип|відео|видео|текст|(?<!\\p{L})(mv|m/v|hd|hq|4k)(?!\\p{L}))[^\\(\\)\\[\\]【】]*[\\)\\]】]",
        RegexOption.IGNORE_CASE,
    )

    /** Хвіст після «|»: «| Official Music Video», «| Прем'єра 2026». */
    private val TAIL = Regex("\\s*\\|[^|]*(official|lyric|audio|video|прем|премьер|кліп|клип)[^|]*$", RegexOption.IGNORE_CASE)
    private val BARE = Regex("\\s+official\\s+(music\\s+|lyric\\s+)?(video|audio)\\s*$", RegexOption.IGNORE_CASE)
    private val HASHTAG = Regex("\\s+#[\\p{L}\\p{N}_]+")

    private fun clean(raw: String): String {
        var t = BRACKETS.replace(raw, "")
        t = TAIL.replace(t, "")
        t = BARE.replace(t, "")
        t = HASHTAG.replace(t, "")
        return Names.cleanTitle(t).trim().ifEmpty { raw.trim() }
    }

    private fun parse(e: Entry): ChartSong {
        val title = clean(e.title)
        // канал «Виконавець - Topic»: назва відео — це лише назва пісні
        val m = if (e.channel.trim().endsWith("- Topic", ignoreCase = true)) Names.cleanChannel(e.channel) to title
        else Names.metaFromEntry(title, e.channel)
        return ChartSong(e.id, m.first, m.second, e.channel, e.durationSec)
    }
}
