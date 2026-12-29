package fi.hsl.transitlog.hfp.azure

import kotlin.test.assertEquals
import org.junit.jupiter.api.Test

class PartNameTest {
    @Test
    fun `the first part keeps the original name`() {
        assertEquals(
            "2026-12-24T01-2_utc_VP.csv.zst",
            getPartName("2026-12-24T01-2_utc_VP.csv.zst", 1),
        )
    }

    @Test
    fun `the part number is added before the extension`() {
        assertEquals(
            "2026-12-24T01-2_utc_VP_private_invalid_part2.csv.zst",
            getPartName("2026-12-24T01-2_utc_VP_private_invalid.csv.zst", 2),
        )
    }

    @Test
    fun `a name without an extension gets the part number at the end`() {
        assertEquals("test_part3", getPartName("test", 3))
    }
}
