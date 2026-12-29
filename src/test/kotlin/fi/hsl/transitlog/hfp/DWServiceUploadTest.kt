package fi.hsl.transitlog.hfp

import fi.hsl.common.hfp.proto.Hfp
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.ExperimentalTime
import org.apache.pulsar.client.api.MessageId
import org.junit.jupiter.api.io.TempDir
import org.mockito.kotlin.mock

@ExperimentalTime
class DWServiceUploadTest {
    @TempDir lateinit var tempDir: Path

    private class RecordingSink(var failing: Boolean = false) : CSVSink {
        val uploads = mutableListOf<Pair<String, String?>>()

        override fun upload(path: Path, name: String, metadata: Map<String, String>) {
            if (failing) {
                throw IllegalStateException("Storage not available")
            }
            uploads += name to metadata["row_count"]
        }
    }

    private val sink = RecordingSink()
    private val acknowledged = mutableListOf<MessageId>()

    private fun createService() =
        DWService(tempDir, 1, sink, RecordingSink(), { acknowledged += it }, emptyList())

    private fun message(receivedAt: String): Hfp.Data {
        val time = Instant.parse(receivedAt)
        return Hfp.Data.newBuilder()
            .setSchemaVersion(1)
            .setTopic(
                Hfp.Topic.newBuilder()
                    .setSchemaVersion(1)
                    .setReceivedAt(time.toEpochMilli())
                    .setTopicPrefix("/hfp/")
                    .setTopicVersion("v2")
                    .setJourneyType(Hfp.Topic.JourneyType.journey)
                    .setTemporalType(Hfp.Topic.TemporalType.ongoing)
                    .setEventType(Hfp.Topic.EventType.PDE)
                    .setTransportMode(Hfp.Topic.TransportMode.bus)
                    .setOperatorId(1)
                    .setVehicleNumber(1)
                    .setUniqueVehicleId("1/1")
            )
            .setPayload(
                Hfp.Payload.newBuilder()
                    .setSchemaVersion(1)
                    .setTst(time.toString())
                    .setTsi(time.epochSecond)
                    .setOday("2026-12-24")
            )
            .build()
    }

    private fun DWService.write(vararg receivedAt: String): List<MessageId> {
        val ids = receivedAt.map { time -> mock<MessageId>().also { addEvent(message(time), it) } }
        writeQueuedEvents()
        return ids
    }

    @Test
    fun `each file is uploaded and acknowledged once`() {
        val service = createService()
        val ids = service.write("2026-12-24T01:16:00Z", "2026-12-24T01:17:00Z")

        service.uploadFiles { true }
        service.uploadFiles { true }

        assertEquals(listOf<Pair<String, String?>>(FILE to "2"), sink.uploads)
        assertEquals(ids, acknowledged)
        assertEquals(0, Files.list(tempDir).use { it.count() })
    }

    @Test
    fun `messages arriving after the upload are uploaded as a new file`() {
        val service = createService()
        val ids = service.write("2026-12-24T01:16:00Z", "2026-12-24T01:17:00Z")
        service.uploadFiles { true }

        val lateIds = service.write("2026-12-24T01:18:00Z")
        service.uploadFiles { true }

        assertEquals(listOf<Pair<String, String?>>(FILE to "2", FILE to "1"), sink.uploads)
        assertEquals(ids + lateIds, acknowledged)
    }

    @Test
    fun `a failed upload is not acknowledged and is tried again`() {
        val service = createService()
        val ids = service.write("2026-12-24T01:16:00Z")

        sink.failing = true
        service.uploadFiles { true }
        assertEquals(emptyList(), acknowledged)

        sink.failing = false
        service.uploadFiles { true }
        assertEquals(listOf<Pair<String, String?>>(FILE to "1"), sink.uploads)
        assertEquals(ids, acknowledged)
    }

    @Test
    fun `files that are not ready are not uploaded`() {
        val service = createService()
        service.write("2026-12-24T01:16:00Z")

        service.uploadFiles()

        assertEquals(emptyList(), sink.uploads)
        assertEquals(emptyList(), acknowledged)
    }

    private companion object {
        const val FILE = "2026-12-24T01-2_utc_PDE.csv.zst"
    }
}
