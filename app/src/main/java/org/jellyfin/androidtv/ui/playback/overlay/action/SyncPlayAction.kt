package org.jellyfin.androidtv.ui.playback.overlay.action

import android.content.Context
import android.view.Gravity
import android.view.View
import android.widget.PopupMenu
import org.jellyfin.androidtv.R
import org.jellyfin.androidtv.ui.playback.PlaybackController
import org.jellyfin.androidtv.ui.playback.overlay.CustomPlaybackTransportControlGlue
import org.jellyfin.androidtv.ui.playback.overlay.VideoPlayerAdapter
import org.jellyfin.androidtv.ui.playback.syncplay.SyncPlayManager
import org.jellyfin.androidtv.util.popupMenu
import org.koin.java.KoinJavaComponent

/**
 * Create, join or leave a SyncPlay group from the playback overlay.
 */
class SyncPlayAction(
	context: Context,
	customPlaybackTransportControlGlue: CustomPlaybackTransportControlGlue,
) : CustomAction(context, customPlaybackTransportControlGlue) {
	private val syncPlayManager =
		KoinJavaComponent.get<SyncPlayManager>(SyncPlayManager::class.java)
	private var popup: PopupMenu? = null

	init {
		initializeWithIcon(R.drawable.ic_users)
	}

	override fun handleClickAction(
		playbackController: PlaybackController,
		videoPlayerAdapter: VideoPlayerAdapter,
		context: Context,
		view: View,
	) {
		videoPlayerAdapter.leanbackOverlayFragment.setFading(false)
		dismissPopup()

		if (syncPlayManager.isActive) {
			popup = popupMenu(context, view, Gravity.END) {
				item(context.getString(R.string.lbl_syncplay_leave)) {
					syncPlayManager.leave()
				}
			}
			finishPopup(videoPlayerAdapter)
			return
		}

		// Listing groups is a round trip, so the menu is built once the answer is in.
		syncPlayManager.loadGroups { groups ->
			dismissPopup()
			popup = popupMenu(context, view, Gravity.END) {
				groups.forEach { group ->
					item(group.groupName) { syncPlayManager.join(group.groupId) }
				}

				item(context.getString(R.string.lbl_syncplay_create)) {
					val name = playbackController.currentlyPlayingItem?.name
						?: context.getString(R.string.lbl_syncplay)
					syncPlayManager.create(name)
				}
			}
			finishPopup(videoPlayerAdapter)
		}
	}

	private fun finishPopup(videoPlayerAdapter: VideoPlayerAdapter) {
		popup?.setOnDismissListener {
			videoPlayerAdapter.leanbackOverlayFragment.setFading(true)
			popup = null
		}
		popup?.show()
	}

	fun dismissPopup() {
		popup?.dismiss()
	}
}
