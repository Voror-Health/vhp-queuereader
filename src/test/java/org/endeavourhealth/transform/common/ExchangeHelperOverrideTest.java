package org.endeavourhealth.transform.common;

import org.endeavourhealth.queuereader.storage.PayloadStorageAccessException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The SFTP Reader sends relative payload paths for configurations that use the shared root, and absolute ones
 * for configurations with their own shared_storage_path. The queue reader's ExchangeHelper must keep the first
 * working as before, read the second as it is, and fail with a clear error when it can't read that location.
 */
class ExchangeHelperOverrideTest {

    private static final String ROOT = "s3://main-bucket/sftpreader";

    private final List<String> probed = new CopyOnWriteArrayList<>();

    @AfterEach
    void resetProbe() {
        ExchangeHelper.setStorageProbe(null);
    }

    private void probeAnswers(boolean readable) {
        ExchangeHelper.setStorageProbe(path -> {
            probed.add(path);
            return readable;
        });
    }

    private static String body(String... paths) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < paths.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"path\":\"").append(paths[i].replace("\\", "\\\\")).append("\",\"size\":10,\"type\":\"T\"}");
        }
        return sb.append(']').toString();
    }

    @Test
    void overrideShadowsLibraryClass() throws Exception {
        String location = ExchangeHelper.class.getProtectionDomain().getCodeSource().getLocation().toString();
        assertFalse(location.endsWith(".jar"), "ExchangeHelper loaded from " + location);
        assertNotNull(ExchangeHelper.class.getDeclaredField("VHP_OVERRIDE"));
    }

    @Test
    void relativePathsGetTheQueueReadersRootAsBefore() {
        probeAnswers(false); //must not be asked
        List<ExchangePayloadFile> files = ExchangeHelper.parseExchangeBody(
                body("EMIS001/2026-11-25T08.00.00/Split/A/file1.csv"), true, ROOT);

        assertEquals(org.apache.commons.io.FilenameUtils.concat(ROOT, "EMIS001/2026-11-25T08.00.00/Split/A/file1.csv"),
                files.get(0).getPath());
        assertTrue(probed.isEmpty());
    }

    @Test
    void relativePathMatchesTheLibrary() {
        //the library's own behaviour, FilenameUtils.concat(root, path), is kept exactly for relative paths
        String rel = "EMIS001/batch/file1.csv";
        assertEquals(org.apache.commons.io.FilenameUtils.concat(ROOT, rel), ExchangeHelper.resolvePath(ROOT, rel));
    }

    @Test
    void absoluteS3PathIsUsedAsItIsAndCheckedOncePerDirectory() {
        probeAnswers(true);
        List<ExchangePayloadFile> files = ExchangeHelper.parseExchangeBody(body(
                "s3://other-bucket/feeds/EMIS002/b1/Split/A/f1.csv",
                "s3://other-bucket/feeds/EMIS002/b1/Split/A/f2.csv",
                "s3://other-bucket/feeds/EMIS002/b1/Split/B/f1.csv"), true, ROOT);

        assertEquals("s3://other-bucket/feeds/EMIS002/b1/Split/A/f1.csv", files.get(0).getPath());
        assertEquals("s3://other-bucket/feeds/EMIS002/b1/Split/B/f1.csv", files.get(2).getPath());
        assertEquals(List.of("s3://other-bucket/feeds/EMIS002/b1/Split/A/f1.csv",
                "s3://other-bucket/feeds/EMIS002/b1/Split/B/f1.csv"), probed);
    }

    @Test
    void absolutePathUnderOwnRootIsNotProbed() {
        probeAnswers(false);
        List<ExchangePayloadFile> files = ExchangeHelper.parseExchangeBody(
                body(ROOT + "/EMIS001/b1/f1.csv"), true, ROOT);
        assertEquals(ROOT + "/EMIS001/b1/f1.csv", files.get(0).getPath());
        assertTrue(probed.isEmpty());
    }

    @Test
    void unreadableS3LocationGivesDescriptiveError() {
        probeAnswers(false);
        PayloadStorageAccessException ex = assertThrows(PayloadStorageAccessException.class,
                () -> ExchangeHelper.parseExchangeBody(body("s3://other-bucket/feeds/EMIS002/b1/f1.csv"), true, ROOT));

        String msg = ex.getMessage();
        assertTrue(msg.contains("s3://other-bucket/feeds/EMIS002/b1/f1.csv"), msg);
        assertTrue(msg.contains("outside this queue reader's shared_storage_path (" + ROOT + ")"), msg);
        assertTrue(msg.contains("bucket 'other-bucket'"), msg);
        assertTrue(msg.contains("s3:GetObject"), msg);
        assertTrue(msg.contains("re-queue"), msg);
    }

    @Test
    void refusedAccessKeepsTheCause() {
        RuntimeException denied = new RuntimeException("Access Denied (Service: Amazon S3; Status Code: 403)");
        ExchangeHelper.setStorageProbe(path -> {
            throw denied;
        });
        PayloadStorageAccessException ex = assertThrows(PayloadStorageAccessException.class,
                () -> ExchangeHelper.parseExchangeBody(body("s3://other-bucket/x/f1.csv"), true, ROOT));
        assertSame(denied, ex.getCause());
        assertTrue(ex.getMessage().contains("Status Code: 403"), ex.getMessage());
    }

    @Test
    void fileSystemLocationIsReallyChecked(@TempDir Path dir) throws IOException {
        //default probe, real files
        Path present = Files.writeString(dir.resolve("present.csv"), "a,b");
        List<ExchangePayloadFile> files = ExchangeHelper.parseExchangeBody(body(present.toString()), true, ROOT);
        assertEquals(present.toString(), files.get(0).getPath());

        Path missing = dir.resolve("not-mounted").resolve("f1.csv");
        PayloadStorageAccessException ex = assertThrows(PayloadStorageAccessException.class,
                () -> ExchangeHelper.parseExchangeBody(body(missing.toString()), true, ROOT));
        assertTrue(ex.getMessage().contains("mount the share"), ex.getMessage());
        assertTrue(ex.getMessage().contains(missing.toString()), ex.getMessage());
    }

    @Test
    void withoutAddingTheRootNothingIsResolvedOrProbed() {
        probeAnswers(false);
        List<ExchangePayloadFile> files = ExchangeHelper.parseExchangeBody(
                body("s3://other-bucket/x/f1.csv", "EMIS001/b/f2.csv"), false, ROOT);
        assertEquals("s3://other-bucket/x/f1.csv", files.get(0).getPath());
        assertEquals("EMIS001/b/f2.csv", files.get(1).getPath());
        assertTrue(probed.isEmpty());
    }

    @Test
    void oldWayHandlesAbsolutePathsInJsonAndNewlineBodies() {
        probeAnswers(true);
        String[] json = ExchangeHelper.parseExchangeBodyOldWay(body("s3://other-bucket/tpp/f1.csv"), ROOT);
        assertArrayEquals(new String[]{"s3://other-bucket/tpp/f1.csv"}, json);

        String[] lines = ExchangeHelper.parseExchangeBodyOldWay("s3://other-bucket/tpp/f1.csv\r\nTPP001/b/f2.csv", ROOT);
        assertEquals("s3://other-bucket/tpp/f1.csv", lines[0]);
        assertEquals(org.apache.commons.io.FilenameUtils.concat(ROOT, "TPP001/b/f2.csv"), lines[1]);

        probeAnswers(false);
        assertThrows(PayloadStorageAccessException.class,
                () -> ExchangeHelper.parseExchangeBodyOldWay("s3://other-bucket/tpp/f1.csv", ROOT));
    }

    @Test
    void absolutePathDetection() {
        assertTrue(ExchangeHelper.isAbsolute("s3://b/k"));
        assertTrue(ExchangeHelper.isAbsolute("/mnt/share/f.csv"));
        assertTrue(ExchangeHelper.isAbsolute("C:\\data\\f.csv"));
        assertTrue(ExchangeHelper.isAbsolute("D:/data/f.csv"));
        assertTrue(ExchangeHelper.isAbsolute("\\\\server\\share\\f.csv"));
        assertFalse(ExchangeHelper.isAbsolute("EMIS001/b/f.csv"));
        assertFalse(ExchangeHelper.isAbsolute("S3/bucket/key")); //library's old-style S3 path, still joined as before
        assertFalse(ExchangeHelper.isAbsolute(""));
    }
}
