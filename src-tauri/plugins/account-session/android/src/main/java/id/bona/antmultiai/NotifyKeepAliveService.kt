package id.bona.antmultiai

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat

/**
 * Layanan latar yang hanya menjaga proses aplikasi tetap hidup, supaya
 * pemantau notifikasi akun Muse tidak dibunuh penghemat baterai.
 *
 * Pemeriksaannya sendiri tetap di Rust dengan irama yang sama; layanan
 * ini tidak menambah permintaan jaringan apa pun. Notifikasi
 * permanennya berprioritas rendah, tanpa suara, dan bisa dimatikan dari
 * pengaturan notifikasi — harganya memang satu notifikasi yang selalu
 * ada, dan itu dinyatakan apa adanya di sana.
 */
class NotifyKeepAliveService : Service() {
    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val notification = buildNotification()
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(NOTIFICATION_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE)
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }
        running = true
        // START_STICKY: kalau sistem tetap membunuh prosesnya, ia
        // menghidupkan layanan ini lagi saat memorinya longgar. Rust-nya
        // ikut hidup lagi bersama proses, dan pemantau mulai dari
        // baseline senyap seperti biasa.
        return START_STICKY
    }

    override fun onDestroy() {
        running = false
        super.onDestroy()
    }

    private fun buildNotification(): Notification {
        val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                AccountSessionLanguage.text("账号消息守护", "Account watcher", "Penjaga kabar akun"),
                NotificationManager.IMPORTANCE_LOW,
            ).apply {
                description = AccountSessionLanguage.text(
                    "保持应用运行，以便检查每个 Muse 账号的新消息",
                    "Keeps the app running so it can check each Muse account for news",
                    "Menjaga aplikasi tetap hidup supaya bisa memeriksa kabar tiap akun Muse",
                )
                setShowBadge(false)
            }
            manager.createNotificationChannel(channel)
        }
        val launch = packageManager.getLaunchIntentForPackage(packageName)
        val pending = launch?.let {
            PendingIntent.getActivity(
                this,
                0,
                it,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
            )
        }
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(applicationInfo.icon)
            .setContentTitle(
                AccountSessionLanguage.text("Ant Multi AI 正在守护账号", "Ant Multi AI is watching your accounts", "Ant Multi AI menjaga kabar akun"),
            )
            .setContentText(
                AccountSessionLanguage.text(
                    "任务完成、需要确认或有新消息时会通知你",
                    "You'll hear about finished work, confirmations, and new messages",
                    "Kabar selesai, perlu konfirmasi, dan pesan baru akan disampaikan",
                ),
            )
            // Detail terbuka seperti notifikasi lain di aplikasi ini:
            // chevron tidak boleh membuka ruang kosong, termasuk di
            // notifikasi permanen yang justru paling sering terlihat.
            .setStyle(
                NotificationCompat.BigTextStyle().bigText(
                    AccountSessionLanguage.text(
                        "这条低优先级通知只是让应用保持运行，以便检查每个 Muse 账号。" +
                            "\n\n任务完成、需要确认或有新消息时，Ant 会另外发出通知，并附上完整内容。" +
                            "\n\n你可以在通知设置里关闭它，但系统之后可能在后台停止应用，检查也会随之停止。",
                        "This low-priority notification only keeps the app running so it can check each Muse account." +
                            "\n\nWhen work finishes, a confirmation is needed, or a new message arrives, Ant sends a separate notification with the full text inside." +
                            "\n\nYou can turn this off in the notification settings, but the system may then stop the app in the background, and the checks stop with it.",
                        "Notifikasi berprioritas rendah ini hanya menjaga aplikasi tetap hidup supaya bisa memeriksa tiap akun Muse." +
                            "\n\nSaat pekerjaan selesai, ada konfirmasi yang ditunggu, atau pesan baru masuk, Ant mengirim notifikasi tersendiri dengan isi utuhnya di dalam." +
                            "\n\nIni bisa dimatikan di pengaturan notifikasi, tapi sistem sesudahnya mungkin menghentikan aplikasi di latar belakang, dan pemeriksaannya ikut berhenti.",
                    ),
                ),
            )
            .setPriority(NotificationCompat.PRIORITY_LOW)
            .setOngoing(true)
            .setShowWhen(false)
            .setContentIntent(pending)
            .build()
    }

    companion object {
        private const val CHANNEL_ID = "notify_keep_alive"
        private const val NOTIFICATION_ID = 0x4E4F54

        @Volatile
        var running: Boolean = false
            private set

        fun setEnabled(context: Context, enabled: Boolean): Boolean {
            val intent = Intent(context, NotifyKeepAliveService::class.java)
            return if (enabled) {
                try {
                    ContextCompat.startForegroundService(context, intent)
                    true
                } catch (_: Throwable) {
                    // Android menolak layanan latar dari latar belakang;
                    // keadaan sungguhannya tetap dilaporkan ke panel.
                    running
                }
            } else {
                context.stopService(intent)
                running = false
                false
            }
        }

        /** true bila aplikasi dikecualikan dari penghemat baterai. */
        fun batteryUnrestricted(context: Context): Boolean? {
            if (Build.VERSION.SDK_INT < Build.VERSION_CODES.M) return null
            val power = context.getSystemService(Context.POWER_SERVICE) as? PowerManager ?: return null
            return power.isIgnoringBatteryOptimizations(context.packageName)
        }
    }
}
