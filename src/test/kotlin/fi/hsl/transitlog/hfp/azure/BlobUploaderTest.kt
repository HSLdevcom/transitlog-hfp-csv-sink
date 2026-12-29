package fi.hsl.transitlog.hfp.azure

import com.azure.storage.blob.BlobServiceClientBuilder
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ThreadLocalRandom
import kotlin.test.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.testcontainers.containers.GenericContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName

@Testcontainers
class BlobUploaderTest {
    @TempDir lateinit var tempDir: Path

    @Container
    val azurite =
        GenericContainer(DockerImageName.parse("mcr.microsoft.com/azure-storage/azurite"))
            .withCommand("azurite-blob --blobHost 0.0.0.0 --blobPort 10000")
            .withExposedPorts(10000)

    private lateinit var connString: String

    @BeforeEach
    fun generateConnString() {
        connString =
            "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://${azurite.host}:${azurite.firstMappedPort}/devstoreaccount1;" // gitleaks:allow
    }

    @Test
    fun `Test uploading blobs`() {
        val testFile = tempDir.resolve("test.dat")

        val data = ByteArray(10 * 1024)
        ThreadLocalRandom.current().nextBytes(data)
        Files.write(testFile, data)

        val uploader = BlobUploader.withConnectionString(connString, "test")
        // Don't add tags to blob because Azurite emulator does not support them
        val uploadedBlobName = uploader.uploadFromFile(testFile)

        assertEquals("test.dat", uploadedBlobName)
    }

    private fun container() =
        BlobServiceClientBuilder()
            .connectionString(connString)
            .buildClient()
            .getBlobContainerClient("test")

    private fun download(blobName: String): String =
        container().getBlobClient(blobName).downloadContent().toString()

    private fun listBlobs(): List<String> = container().listBlobs().map { it.name }

    private fun upload(contents: String, blobName: String = "2026-12-24T01-2_utc_PDE.csv.zst") =
        BlobUploader.withConnectionString(connString, "test")
            .uploadFromFile(
                tempDir.resolve("file").also { Files.writeString(it, contents) },
                blobName,
            )

    @Test
    fun `late data does not overwrite an existing blob`() {
        assertEquals("2026-12-24T01-2_utc_PDE.csv.zst", upload("first"))
        assertEquals("2026-12-24T01-2_utc_PDE_part2.csv.zst", upload("late"))
        assertEquals("2026-12-24T01-2_utc_PDE_part3.csv.zst", upload("very late"))

        assertEquals("first", download("2026-12-24T01-2_utc_PDE.csv.zst"))
        assertEquals("late", download("2026-12-24T01-2_utc_PDE_part2.csv.zst"))
        assertEquals("very late", download("2026-12-24T01-2_utc_PDE_part3.csv.zst"))
    }

    @Test
    fun `uploading the same file again does not create another blob`() {
        upload("first")
        upload("late")

        assertEquals("2026-12-24T01-2_utc_PDE.csv.zst", upload("first"))
        assertEquals("2026-12-24T01-2_utc_PDE_part2.csv.zst", upload("late"))

        assertEquals(2, listBlobs().size)
    }

    @Test
    fun `a file larger than one block is not overwritten either`() {
        val first = "a".repeat(9 * 1024 * 1024)
        val late = "b".repeat(9 * 1024 * 1024)

        assertEquals("2026-12-24T01-2_utc_PDE.csv.zst", upload(first))
        assertEquals("2026-12-24T01-2_utc_PDE_part2.csv.zst", upload(late))
        assertEquals("2026-12-24T01-2_utc_PDE.csv.zst", upload(first))

        assertEquals(first, download("2026-12-24T01-2_utc_PDE.csv.zst"))
        assertEquals(late, download("2026-12-24T01-2_utc_PDE_part2.csv.zst"))
    }

    @Test
    fun `each part gets its own tags`() {
        val name = "2026-12-24T01-2_utc_PDE.csv.zst"
        val firstTags = mapOf("eventType" to "PDE", "min_tst" to "2026-12-24T01:15:00.123Z")
        val lateTags = mapOf("eventType" to "PDE", "min_tst" to "2026-12-24T01:29:59Z")

        val uploader = BlobUploader.withConnectionString(connString, "test")
        val file = tempDir.resolve("file")
        Files.writeString(file, "first")
        uploader.uploadFromFile(file, name, firstTags)
        Files.writeString(file, "late")
        val lateName = uploader.uploadFromFile(file, name, lateTags)

        assertEquals(firstTags, container().getBlobClient(name).tags)
        assertEquals(lateTags, container().getBlobClient(lateName).tags)
    }

    @Test
    fun `a blob without a checksum is not overwritten`() {
        val name = "2026-12-24T01-2_utc_PDE.csv.zst"
        container().create()
        container().getBlobClient(name).blockBlobClient.getBlobOutputStream(true).use {
            it.write("old version".toByteArray())
        }

        assertEquals("2026-12-24T01-2_utc_PDE_part2.csv.zst", upload("late"))
        assertEquals("old version", download(name))
    }
}
