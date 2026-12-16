package org.endeavourhealth.queuereader;

import org.endeavourhealth.common.config.ConfigManager;
import org.endeavourhealth.common.security.keycloak.client.KeycloakClient;
import org.endeavourhealth.core.database.dal.usermanager.caching.OrganisationCache;
import org.endeavourhealth.core.database.dal.usermanager.caching.ProjectCache;
import org.endeavourhealth.core.database.rdbms.datagenerator.RdbmsSubscriberZipFileUUIDsDal;
import org.endeavourhealth.core.queueing.QueueHelper;
import org.endeavourhealth.im.client.IMClient;
import org.endeavourhealth.queuereader.casdoor.CasdoorServiceAuth;
import org.endeavourhealth.queuereader.casdoor.IMClientTokens;
import org.endeavourhealth.queuereader.casdoor.ServiceAuthConfig;
import org.endeavourhealth.queuereader.datasteward.DataStewardClient;
import org.endeavourhealth.queuereader.datasteward.DataStewardConfig;
import org.endeavourhealth.transform.common.ExchangeHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URL;
import java.security.CodeSource;

/**
 * New for the VHP port: sets up what replaced the Keycloak / Data Sharing Manager pieces, straight after
 * {@code ConfigManager.initialize} in {@link Main}.
 *
 * <ul>
 *     <li>the Casdoor service token ({@link CasdoorServiceAuth}), used for DataSteward and by the overridden
 *     {@code KeycloakClient} that the transforms call, and by {@code IMClient} (the transforms' IM lookups);</li>
 *     <li>the DataSteward client, which answers the pipeline's DPA checks through the overridden
 *     {@code OrganisationCache}, and the protocol step's subscriber lookup through the overridden
 *     {@code ProjectCache}.</li>
 * </ul>
 *
 * <p>A missing or wrong {@code datasteward} / {@code auth} row does not stop the Queue Reader (queue readers whose
 * pipeline does no DPA check and calls no secured service keep working), but every such call then fails with an
 * error naming the row, so the exchange is rejected and retried as for any other failure.</p>
 *
 * <p>The overrides, however, must be the classes actually loaded: if one is the library copy, DPA checks or
 * subscriber lookups would silently read the old Data Sharing Manager tables (or tokens come from Keycloak), so
 * {@link #checkOverrides()} stops the program.</p>
 */
public final class QueueReaderServices {

    private static final Logger LOG = LoggerFactory.getLogger(QueueReaderServices.class);

    private QueueReaderServices() {
    }

    public static void initialise() {
        checkOverrides();
        initialiseIMClient();
        initialiseCasdoorAndDataSteward();
    }

    /** IMClient sends this app's Casdoor service token (not a service user from information-model/api-internal). */
    static void initialiseIMClient() {
        IMClient.setTokenProvider(new IMClientTokens());
    }

    static void initialiseCasdoorAndDataSteward() {
        try {
            ServiceAuthConfig authConfig = ServiceAuthConfig.fromConfigManager();
            CasdoorServiceAuth.initialise(CasdoorServiceAuth.create(authConfig));
            LOG.info("Casdoor service token: {}", authConfig);
        } catch (Exception ex) {
            LOG.error("Failed to set up the Casdoor service token for app_id " + ConfigManager.getAppId()
                    + " - DPA checks, subscriber lookups and calls to the UPRN API / DDS-UI will fail until the '" + ServiceAuthConfig.CONFIG_ID
                    + "' / '" + ServiceAuthConfig.AUTH_CONFIG_ID + "' config rows are fixed", ex);
            return;
        }

        try {
            DataStewardConfig config = DataStewardConfig.fromConfigManager();
            DataStewardClient.initialise(DataStewardClient.create(config, CasdoorServiceAuth.getInstance()));
            LOG.info("DataSteward DPA checks enabled: {}", config);
        } catch (Exception ex) {
            LOG.error("Failed to set up the DataSteward client - DPA checks and subscriber lookups will fail until the '"
                    + DataStewardConfig.CONFIG_ID + "' config row is fixed", ex);
        }
    }

    /**
     * Throws if the library copy of an overridden class was loaded instead of this app's copy.
     */
    static void checkOverrides() {
        checkOverride(OrganisationCache.class, "DPA checks would read the old Data Sharing Manager tables instead of DataSteward");
        checkOverride(ProjectCache.class, "the protocol step would read subscriber (distribution project) config from the old Data Sharing Manager tables instead of DataSteward");
        checkOverride(KeycloakClient.class, "the transforms would ask Keycloak for tokens instead of Casdoor");
        checkOverride(ExchangeHelper.class, "payload files that an SFTP Reader configuration stored under its own shared_storage_path (absolute paths) would be looked for under this queue reader's shared_storage_path instead");
        checkOverride(RdbmsSubscriberZipFileUUIDsDal.class, "data for subscribers with \"delivery\": \"vhp-subscriber\" would go to the data_generator tables instead of the vhp-subscriber service");
        checkOverride(QueueHelper.class, "SubscriberFullLoad and the other routines that queue exchanges would look for the exchanges EdsInbound, EdsProtocol... and fail on systems that call them Vhp*");
        // not an override: vhp-information-model's port, which replaces the JDK 8 library 1.25 (same class name)
        checkMarker(IMClient.class, "VHP_PORT", "the transforms would call the IM with the JDK 8 library IMClient (javax JAX-RS, Keycloak, no timeouts)",
                "The queue reader must depend on vhp-information-model's org.endeavourhealth.im:vhp-im-client (see pom.xml).");
    }

    static void checkOverride(Class<?> cls, String consequence) {
        checkMarker(cls, "VHP_OVERRIDE", consequence,
                "The jar must be built by vhp-queuereader's pom (src/assembly/jar-with-dependencies.xml).");
    }

    static void checkMarker(Class<?> cls, String marker, String consequence, String fix) {
        boolean isOverride;
        try {
            cls.getDeclaredField(marker);
            isOverride = true;
        } catch (NoSuchFieldException ex) {
            isOverride = false;
        }

        String where = describeLocation(cls);
        if (!isOverride) {
            throw new IllegalStateException("The library copy of " + cls.getName() + " was loaded (from " + where
                    + ") instead of the Queue Reader's copy, so " + consequence
                    + ". " + fix);
        }
        LOG.debug("{}: the Queue Reader's copy is active (loaded from {})", cls.getName(), where);
    }

    private static String describeLocation(Class<?> cls) {
        CodeSource source = cls.getProtectionDomain().getCodeSource();
        URL location = source == null ? null : source.getLocation();
        return location == null ? "unknown" : location.toString();
    }
}
