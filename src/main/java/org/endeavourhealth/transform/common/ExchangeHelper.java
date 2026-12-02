package org.endeavourhealth.transform.common;

import com.google.gson.JsonSyntaxException;
import org.apache.commons.io.FilenameUtils;
import org.endeavourhealth.common.utility.FileHelper;
import org.endeavourhealth.common.utility.JsonSerializer;
import org.endeavourhealth.core.database.dal.admin.models.Service;
import org.endeavourhealth.core.database.dal.audit.models.Exchange;
import org.endeavourhealth.core.database.dal.audit.models.HeaderKeys;
import org.endeavourhealth.queuereader.storage.PayloadStorageAccessException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * VHP override of the Transforms library's {@code ExchangeHelper} (same fully-qualified name; the library copy is
 * left out of the fat jar, see src/assembly/jar-with-dependencies.xml and README "Overridden library classes").
 *
 * <p>Copied from {@code endeavour/Transforms} and changed only in how a payload file's path is resolved:
 * <ul>
 *     <li>A <b>relative</b> path (what the SFTP Reader has always sent) gets this queue reader's
 *     {@code shared_storage_path} (config row {@code queuereader}/{@code common_config}) put in front, as before.</li>
 *     <li>An <b>absolute</b> path ({@code s3://bucket/...}, {@code /mnt/...}, {@code C:\...}) is used as it is. The VHP
 *     SFTP Reader sends these for a configuration that has its own {@code shared_storage_path}. The library joined
 *     them onto the queue reader's root, which gave a wrong path such as {@code <root>/s3:/bucket/...}.</li>
 *     <li>When an absolute path is outside this queue reader's own root, the location is checked before the
 *     transform starts (one file per directory). If it can't be read, a {@link PayloadStorageAccessException}
 *     names the location and what to set up, rather than the transform failing later on a bare
 *     {@code FileNotFoundException} or {@code AmazonS3Exception: Access Denied}.</li>
 * </ul>
 * Everything else is the library code unchanged.
 */
public class ExchangeHelper {
    private static final Logger LOG = LoggerFactory.getLogger(ExchangeHelper.class);

    //checked by QueueReaderServices at start-up: proves this copy, not the library's, was loaded
    @SuppressWarnings("unused")
    private static final String VHP_OVERRIDE = "absolute-payload-paths";

    public static final UUID DUMMY_BATCH_ID = UUID.fromString("00000000-0000-0000-0000-000000000000"); //used as a non-null batch ID when we don't have one

    //a URI-style storage location, e.g. s3://bucket/key
    private static final Pattern URI_SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]*://.*");
    //a Windows drive path, e.g. C:\data or C:/data
    private static final Pattern WINDOWS_DRIVE = Pattern.compile("^[A-Za-z]:[\\\\/].*");

    /** How a location outside the queue reader's own root is checked. Replaced in tests. */
    interface StorageProbe {
        /** True if the file exists and can be read; false if it doesn't exist; throws if access is refused. */
        boolean canRead(String path) throws Exception;
    }

    static final StorageProbe DEFAULT_PROBE = path -> {
        if (path.startsWith("s3://")) {
            //HEAD on the object: false for 404, AmazonS3Exception for 403 / wrong region etc.
            return FileHelper.fileExists(path);
        }
        File f = new File(path);
        return f.isFile() && f.canRead();
    };

    private static volatile StorageProbe probe = DEFAULT_PROBE;

    static void setStorageProbe(StorageProbe newProbe) {
        probe = newProbe == null ? DEFAULT_PROBE : newProbe;
    }

    public static List<ExchangePayloadFile> parseExchangeBody(String exchangeBody) {
        return parseExchangeBody(exchangeBody, true);
    }

    public static List<ExchangePayloadFile> parseExchangeBody(String exchangeBody, boolean addSharedStoragePath) {
        String sharedStoragePath = TransformConfig.instance().getSharedStoragePath();
        return parseExchangeBody(exchangeBody, addSharedStoragePath, sharedStoragePath);
    }

    static List<ExchangePayloadFile> parseExchangeBody(String exchangeBody, boolean addSharedStoragePath, String sharedStoragePath) {

        List<ExchangePayloadFile> ret = new ArrayList<>();

        ExchangePayloadFile[] files = JsonSerializer.deserialize(exchangeBody, ExchangePayloadFile[].class);

        for (int i = 0; i < files.length; i++) {
            ExchangePayloadFile file = files[i];
            if (addSharedStoragePath) {
                String path = resolvePath(sharedStoragePath, file.getPath());
                file.setPath(path);
            }
            ret.add(file);
        }

        if (addSharedStoragePath) {
            List<String> paths = new ArrayList<>();
            for (ExchangePayloadFile file : ret) {
                paths.add(file.getPath());
            }
            checkExternalLocations(paths, sharedStoragePath);
        }

        return ret;
    }

    /**
     * tokenises the exchange body into a list of file names and prepends each element with the shared storage path,
     * so they're ready for access
     */
    public static String[] parseExchangeBodyOldWay(String exchangeBody) {
        String sharedStoragePath = TransformConfig.instance().getSharedStoragePath();
        return parseExchangeBodyOldWay(exchangeBody, sharedStoragePath);
    }

    static String[] parseExchangeBodyOldWay(String exchangeBody, String sharedStoragePath) {
        String[] ret;
        try {
            ExchangePayloadFile[] files = JsonSerializer.deserialize(exchangeBody, ExchangePayloadFile[].class);

            ret = new String[files.length];
            for (int i=0; i<files.length; i++) {
                ExchangePayloadFile file = files[i];
                String path = resolvePath(sharedStoragePath, file.getPath());
                file.setPath(path);
                ret[i] = file.getPath();
            }

        } catch (JsonSyntaxException ex) {
            //if the JSON can't be parsed, then it'll be the old format of body that isn't JSON

            //split by /n but trim each one, in case there's a sneaky /r in there
            String[] files = exchangeBody.split("\n");
            for (int i=0; i<files.length; i++) {
                String file = files[i].trim();
                String filePath = resolvePath(sharedStoragePath, file);
                files[i] = filePath;
            }

            ret = files;
        }

        checkExternalLocations(java.util.Arrays.asList(ret), sharedStoragePath);
        return ret;
    }

    /**
     * VHP: a relative payload path is joined onto the queue reader's shared storage root (library behaviour);
     * an absolute one is returned as it is.
     */
    static String resolvePath(String sharedStoragePath, String path) {
        if (isAbsolute(path)) {
            return path;
        }
        return FilenameUtils.concat(sharedStoragePath, path);
    }

    static boolean isAbsolute(String path) {
        if (path == null || path.isEmpty()) {
            return false;
        }
        return URI_SCHEME.matcher(path).matches()
                || WINDOWS_DRIVE.matcher(path).matches()
                || path.startsWith("/")
                || path.startsWith("\\");
    }

    static boolean isUnderRoot(String path, String root) {
        if (root == null || root.isEmpty()) {
            return false;
        }
        String r = stripEndSeparators(root);
        return path.equals(r) || path.startsWith(r + "/") || path.startsWith(r + "\\");
    }

    /**
     * VHP: for files outside the queue reader's own root, check (one file per directory) that the location can be
     * read, and fail with an error that says where the files are and what access is missing.
     */
    static void checkExternalLocations(List<String> paths, String sharedStoragePath) {
        Map<String, String> firstFilePerDir = new LinkedHashMap<>();
        for (String path : paths) {
            if (path == null || !isAbsolute(path) || isUnderRoot(path, sharedStoragePath)) {
                continue;
            }
            firstFilePerDir.putIfAbsent(FilenameUtils.getFullPathNoEndSeparator(path), path);
        }

        for (Map.Entry<String, String> entry : firstFilePerDir.entrySet()) {
            String dir = entry.getKey();
            String file = entry.getValue();
            boolean readable;
            try {
                readable = probe.canRead(file);
            } catch (Exception ex) {
                throw new PayloadStorageAccessException(describe(file, dir, sharedStoragePath,
                        "access was refused or failed (" + ex.getClass().getSimpleName() + ": " + ex.getMessage() + ")"), ex);
            }
            if (!readable) {
                throw new PayloadStorageAccessException(describe(file, dir, sharedStoragePath,
                        "the file was not found or can't be read"));
            }
            LOG.debug("Payload files in {} (outside shared_storage_path {}) are readable", dir, sharedStoragePath);
        }
    }

    private static String describe(String file, String dir, String sharedStoragePath, String problem) {
        String how;
        if (file.startsWith("s3://")) {
            String bucket = file.substring("s3://".length());
            int slash = bucket.indexOf('/');
            if (slash > -1) {
                bucket = bucket.substring(0, slash);
            }
            how = "give the queue reader's AWS identity (the default AWS credentials chain on this host) s3:GetObject"
                    + " and s3:ListBucket on bucket '" + bucket + "' (the queue reader's S3 client uses region eu-west-2,"
                    + " so the bucket must be there too)";
        } else {
            how = "make " + dir + " available to the queue reader at the same path (mount the share on this host"
                    + " and let the queue reader's OS user read it)";
        }
        return "Exchange payload file " + file + " is stored outside this queue reader's shared_storage_path ("
                + sharedStoragePath + "), and " + problem + ". The SFTP Reader configuration that sent it has its own"
                + " shared_storage_path (SFTP Reader DB, configuration.shared_storage_path). To fix: " + how
                + "; or, if the file was moved or deleted, put it back. Once fixed, re-queue the exchange."
                + " Alternatively clear that configuration's shared_storage_path so its files go to the shared root.";
    }

    private static String stripEndSeparators(String s) {
        int end = s.length();
        while (end > 0 && (s.charAt(end - 1) == '/' || s.charAt(end - 1) == '\\')) {
            end--;
        }
        return s.substring(0, end);
    }

    /*public static String[] parseExchangeBodyOldWay(String exchangeBody) {
        String sharedStoragePath = TransformConfig.instance().getSharedStoragePath();

        //split by /n but trim each one, in case there's a sneaky /r in there
        String[] files = exchangeBody.split("\n");
        for (int i=0; i<files.length; i++) {
            String file = files[i].trim();
            String filePath = FilenameUtils.concat(sharedStoragePath, file);
            files[i] = filePath;
        }

        return files;
    }*/

    public static void filterFileTypes(List<ExchangePayloadFile> files, Service service, UUID exchangeId) throws Exception {
        String odsCode = service.getLocalId();

        Set<String> filteredTypes = TransformConfig.instance().getFilteredFileTypes(odsCode);
        if (filteredTypes == null || filteredTypes.isEmpty()) {
            return;
        }

        LOG.info("Will only process " + filteredTypes.size() + " file types: " + String.join(", ", filteredTypes));

        for (int i=files.size()-1; i>=0; i--) {
            ExchangePayloadFile file = files.get(i);
            if (!filteredTypes.contains(file.getType())) {
                files.remove(i);
            }
        }

        //write to exchange_event so we can see this happened
        AuditWriter.writeExchangeEvent(exchangeId, "Automatically filtering on file types (" + String.join(", ", filteredTypes) + ") leaving " + files.size() + " files");
    }

    /**
     * checks if this exchange has the "last message" header key
     */
    public static boolean isLastMessage(Exchange exchange) {
        Boolean b = exchange.getHeaderAsBoolean(HeaderKeys.LastMessageForExchange);
        return b != null && b.booleanValue();
    }

    /**
     * checks if an exchange has been flagged to not allow re-queueing
     */
    public static boolean isAllowRequeueing(Exchange exchange) {
        Boolean b = exchange.getHeaderAsBoolean(HeaderKeys.AllowQueueing);
        return b == null || b.booleanValue();
    }

}
