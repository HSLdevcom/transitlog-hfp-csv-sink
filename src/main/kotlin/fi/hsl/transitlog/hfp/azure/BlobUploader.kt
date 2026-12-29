package fi.hsl.transitlog.hfp.azure

import com.azure.core.util.Context
import com.azure.identity.DefaultAzureCredentialBuilder
import com.azure.storage.blob.BlobClient
import com.azure.storage.blob.BlobServiceClient
import com.azure.storage.blob.BlobServiceClientBuilder
import com.azure.storage.blob.models.BlobErrorCode
import com.azure.storage.blob.models.BlobHttpHeaders
import com.azure.storage.blob.models.BlobRequestConditions
import com.azure.storage.blob.models.BlobStorageException
import com.azure.storage.blob.models.ParallelTransferOptions
import com.azure.storage.blob.options.BlobUploadFromFileOptions
import java.nio.file.Files
import java.nio.file.Path
import mu.KotlinLogging
import org.apache.commons.codec.digest.DigestUtils

private const val BLOCK_SIZE = 4L * 1024 * 1024 // 4MiB
private const val MAX_PARTS = 100

class BlobUploader
private constructor(
    private val blobServiceClient: BlobServiceClient,
    private val blobContainer: String,
) {
    private val log = KotlinLogging.logger {}

    companion object {
        fun withDefaultAzureCredential(
            blobAccountName: String,
            blobContainer: String,
        ): BlobUploader {
            val client =
                BlobServiceClientBuilder()
                    .endpoint("https://$blobAccountName.blob.core.windows.net")
                    .credential(DefaultAzureCredentialBuilder().build())
                    .buildClient()

            return BlobUploader(client, blobContainer)
        }

        fun withConnectionString(connectionString: String, blobContainer: String): BlobUploader {
            val client = BlobServiceClientBuilder().connectionString(connectionString).buildClient()

            return BlobUploader(client, blobContainer)
        }
    }

    private val blobContainerClient by lazy {
        val containerClient = blobServiceClient.getBlobContainerClient(blobContainer)

        if (containerClient.exists()) {
            containerClient
        } else {
            blobServiceClient.createBlobContainer(blobContainer)
        }
    }

    /**
     * Uploads the file and returns the name of the blob it was saved to. Never overwrites a blob:
     * if [blobName] is taken by other data (e.g. messages that arrived after the file of their
     * quarter hour had been uploaded), the file is saved next to it with a part number in the name.
     */
    fun uploadFromFile(
        path: Path,
        blobName: String = path.fileName.toString(),
        metadata: Map<String, String> = emptyMap(),
    ): String {
        val md5 = Files.newInputStream(path).use { DigestUtils.md5(it) }

        for (part in 1..MAX_PARTS) {
            val partName = getPartName(blobName, part)
            val blobClient = blobContainerClient.getBlobClient(partName)

            log.info { "Uploading $path to blob $partName (tags: $metadata)" }
            if (createBlob(blobClient, path, md5, metadata)) {
                log.info { "Done uploading $path" }
                return partName
            }

            // The same file can be uploaded again if something failed after the previous upload
            if (md5.contentEquals(blobClient.properties.contentMd5)) {
                log.info { "Blob $partName already has the contents of $path" }
                return partName
            }
            log.warn { "Blob $partName already exists with other data, it will not be overwritten" }
        }

        throw IllegalStateException("Blob $blobName already has $MAX_PARTS parts")
    }

    /** Creates the blob and its tags in one operation. Returns false if the blob already exists. */
    private fun createBlob(
        blobClient: BlobClient,
        path: Path,
        md5: ByteArray,
        tags: Map<String, String>,
    ): Boolean {
        if (blobClient.exists()) {
            return false
        }

        val options =
            BlobUploadFromFileOptions(path.toString())
                .setParallelTransferOptions(
                    ParallelTransferOptions()
                        .setBlockSizeLong(BLOCK_SIZE)
                        .setMaxSingleUploadSizeLong(BLOCK_SIZE)
                )
                .setHeaders(BlobHttpHeaders().setContentMd5(md5))
                // Fail instead of overwriting if the blob was created after the check above
                .setRequestConditions(BlobRequestConditions().setIfNoneMatch("*"))
        if (tags.isNotEmpty()) {
            options.setTags(tags)
        }

        return try {
            blobClient.uploadFromFileWithResponse(options, null, Context.NONE)
            true
        } catch (e: BlobStorageException) {
            if (e.errorCode != BlobErrorCode.BLOB_ALREADY_EXISTS) {
                throw e
            }
            false
        }
    }
}

/**
 * Name for the given part of a blob, e.g. 2026-01-01T01-2_utc_VP.csv.zst for the first part and
 * 2026-01-01T01-2_utc_VP_part2.csv.zst for the second one. The beginning and the extension stay the
 * same, because the readers of the blobs use them.
 */
internal fun getPartName(blobName: String, part: Int): String {
    if (part == 1) {
        return blobName
    }
    val baseName = blobName.substringBefore('.')
    return "${baseName}_part$part${blobName.removePrefix(baseName)}"
}
