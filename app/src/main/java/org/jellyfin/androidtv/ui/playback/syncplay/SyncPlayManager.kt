package org.jellyfin.androidtv.ui.playback.syncplay

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.jellyfin.androidtv.ui.playback.PlaybackControllerContainer
import org.jellyfin.sdk.api.client.ApiClient
import org.jellyfin.sdk.api.client.exception.ApiClientException
import org.jellyfin.sdk.api.client.extensions.syncPlayApi
import org.jellyfin.sdk.model.api.GroupInfoDto
import org.jellyfin.sdk.model.api.GroupUpdate
import org.jellyfin.sdk.model.api.GroupUpdateType
import org.jellyfin.sdk.model.api.IgnoreWaitRequestDto
import org.jellyfin.sdk.model.api.JoinGroupRequestDto
import org.jellyfin.sdk.model.api.BaseItemDto
import org.jellyfin.sdk.model.api.NewGroupRequestDto
import org.jellyfin.sdk.model.api.PlayRequestDto
import org.jellyfin.sdk.model.api.ReadyRequestDto
import org.jellyfin.sdk.model.api.SeekRequestDto
import org.jellyfin.sdk.model.api.SendCommand
import org.jellyfin.sdk.model.api.SendCommandType
import timber.log.Timber
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.UUID

/**
 * Minimal SyncPlay client: group membership plus play/pause/seek relaying.
 *
 * Inbound commands are applied as soon as they arrive rather than being scheduled for the
 * [SendCommand.when] instant, so no server clock synchronisation is needed. On a LAN the
 * resulting skew between clients is a few milliseconds.
 *
 * There is deliberately no continuous drift correction. Clients re-align on every pause,
 * unpause and seek, because those commands carry an absolute position; divergence can only
 * build up within one uninterrupted stretch of playback.
 */
class SyncPlayManager(
	private val api: ApiClient,
	private val playbackControllerContainer: PlaybackControllerContainer,
) {
	private companion object {
		/** Only re-seek on unpause when further off than this, to avoid a pointless stutter. */
		const val POSITION_TOLERANCE_MS = 2_000L
		const val TICKS_PER_MS = 10_000L
	}

	private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

	private val _groupId = MutableStateFlow<UUID?>(null)
	val groupId: StateFlow<UUID?> = _groupId.asStateFlow()

	private val _groupName = MutableStateFlow<String?>(null)
	val groupName: StateFlow<String?> = _groupName.asStateFlow()

	/** Learned from inbound commands; needed to report readiness. */
	private var playlistItemId: UUID? = null

	/**
	 * The queue this client last published or was told to play.
	 *
	 * Applying an inbound queue starts playback, which builds a new PlaybackController, which
	 * would publish the queue straight back and bounce for ever. Comparing against what we
	 * already know breaks that loop by state rather than by timing, which matters because
	 * starting playback is asynchronous.
	 */
	private var lastQueueIds: List<UUID>? = null
	private var lastQueueIndex: Int = -1

	/**
	 * True while a server command is being applied to the player. Guards against the local
	 * playback UI turning an inbound command back into an outbound one.
	 */
	@Volatile
	var isApplyingRemoteCommand: Boolean = false
		private set

	val isActive: Boolean get() = _groupId.value != null

	// region Group management

	suspend fun listGroups(): List<GroupInfoDto> = try {
		api.syncPlayApi.syncPlayGetGroups().content
	} catch (err: ApiClientException) {
		Timber.e(err, "Unable to list SyncPlay groups")
		emptyList()
	}

	suspend fun createGroup(name: String) = runCatchingApi("create group") {
		val group = api.syncPlayApi.syncPlayCreateGroup(NewGroupRequestDto(groupName = name)).content
		// GroupJoined normally follows over the socket, but set it here so the UI updates at once.
		_groupId.value = group.groupId
		_groupName.value = group.groupName
		dontBlockTheGroup()
	}

	suspend fun joinGroup(id: UUID) = runCatchingApi("join group") {
		api.syncPlayApi.syncPlayJoinGroup(JoinGroupRequestDto(groupId = id))
	}

	suspend fun leaveGroup() = runCatchingApi("leave group") {
		api.syncPlayApi.syncPlayLeaveGroup()
		clearGroup()
	}

	/**
	 * Tell the server not to hold the group up waiting for this client. Without drift
	 * correction we never participate in the ready/wait handshake in a meaningful way, and
	 * blocking everyone else while buffering would be worse than being slightly behind.
	 */
	private suspend fun dontBlockTheGroup() = runCatchingApi("set ignore wait") {
		api.syncPlayApi.syncPlaySetIgnoreWait(IgnoreWaitRequestDto(ignoreWait = true))
	}

	private fun clearGroup() {
		_groupId.value = null
		_groupName.value = null
		playlistItemId = null
		lastQueueIds = null
		lastQueueIndex = -1
	}

	/** Fetch the open groups and deliver them on the main thread, for menu building. */
	fun loadGroups(onResult: (List<GroupInfoDto>) -> Unit) {
		scope.launch {
			val groups = listGroups()
			withContext(Dispatchers.Main) { onResult(groups) }
		}
	}

	/** Note a queue the server told us to play, so we do not echo it back. */
	fun rememberQueue(ids: List<UUID>, index: Int) {
		lastQueueIds = ids
		lastQueueIndex = index
	}

	/** Tell the group what this client just started playing. */
	fun publishQueue(items: List<BaseItemDto>?, index: Int) {
		if (!isActive || items.isNullOrEmpty()) return

		val ids = items.map { it.id }
		if (ids == lastQueueIds && index == lastQueueIndex) return

		rememberQueue(ids, index)
		val startTicks = items.getOrNull(index)?.userData?.playbackPositionTicks ?: 0L
		request("set new queue") {
			api.syncPlayApi.syncPlaySetNewQueue(PlayRequestDto(ids, index, startTicks))
		}
	}

	fun create(name: String) { scope.launch { createGroup(name) } }

	fun join(id: UUID) { scope.launch { joinGroup(id) } }

	fun leave() { scope.launch { leaveGroup() } }

	// endregion

	// region Outbound: local intent becomes a group request

	/**
	 * The local player is never driven directly while in a group. We ask the server, the
	 * server tells everyone, and [onCommand] moves this player. That keeps the group
	 * consistent and means outbound and inbound never share a code path.
	 */
	fun requestPause() = request("pause") { api.syncPlayApi.syncPlayPause() }

	fun requestUnpause() = request("unpause") { api.syncPlayApi.syncPlayUnpause() }

	fun requestSeek(positionMs: Long) = request("seek") {
		api.syncPlayApi.syncPlaySeek(SeekRequestDto(positionTicks = positionMs * TICKS_PER_MS))
	}

	/**
	 * Both values are read by the caller on the main thread: this runs on a background
	 * dispatcher, and ExoPlayer throws if it is touched from anywhere but the main thread.
	 */
	fun reportReady(positionMs: Long, isPlaying: Boolean) {
		val itemId = playlistItemId ?: return
		request("report ready") {
			api.syncPlayApi.syncPlayReady(
				ReadyRequestDto(
					LocalDateTime.now(ZoneOffset.UTC),
					positionMs * TICKS_PER_MS,
					isPlaying,
					itemId,
				)
			)
		}
	}

	private fun request(what: String, block: suspend () -> Unit) {
		if (!isActive) return
		scope.launch { runCatchingApi(what, block) }
	}

	private suspend fun runCatchingApi(what: String, block: suspend () -> Unit) {
		try {
			block()
		} catch (err: ApiClientException) {
			Timber.e(err, "SyncPlay: unable to %s", what)
		}
	}

	// endregion

	// region Inbound: server commands drive the player

	suspend fun onCommand(command: SendCommand) = withContext(Dispatchers.Main) {
		command.playlistItemId.let { playlistItemId = it }

		val controller = playbackControllerContainer.playbackController
		if (controller == null) {
			Timber.d("SyncPlay: ignoring %s, nothing is playing", command.command)
			return@withContext
		}

		val targetMs = command.positionTicks?.let { it / TICKS_PER_MS }
		Timber.i("SyncPlay: applying %s at %s ms", command.command, targetMs)

		isApplyingRemoteCommand = true
		try {
			when (command.command) {
				SendCommandType.PAUSE -> if (!controller.isPaused) controller.pause()

				SendCommandType.UNPAUSE -> {
					// play(position) only resumes; it ignores the position when paused, so
					// align first and start afterwards.
					if (targetMs != null && isOffBy(controller.currentPosition, targetMs)) {
						controller.seek(targetMs)
					}
					if (!controller.isPlaying) controller.play(controller.currentPosition)
				}

				SendCommandType.SEEK -> if (targetMs != null) controller.seek(targetMs)

				SendCommandType.STOP -> controller.endPlayback(true)
			}
		} finally {
			isApplyingRemoteCommand = false
		}

		if (command.command != SendCommandType.STOP) {
			reportReady(controller.currentPosition, controller.isPlaying)
		}
	}

	private fun isOffBy(currentMs: Long, targetMs: Long) =
		kotlin.math.abs(currentMs - targetMs) > POSITION_TOLERANCE_MS

	fun onGroupUpdate(update: GroupUpdate) {
		Timber.i("SyncPlay: group update %s", update.type)

		when (update.type) {
			GroupUpdateType.GROUP_JOINED -> {
				_groupId.value = update.groupId
				scope.launch { dontBlockTheGroup() }
			}

			GroupUpdateType.GROUP_LEFT,
			GroupUpdateType.NOT_IN_GROUP,
			GroupUpdateType.GROUP_DOES_NOT_EXIST,
			GroupUpdateType.LIBRARY_ACCESS_DENIED -> clearGroup()

			else -> Unit
		}
	}

	// endregion
}
