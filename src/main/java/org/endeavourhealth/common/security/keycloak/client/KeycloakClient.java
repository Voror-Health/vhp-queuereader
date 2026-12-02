package org.endeavourhealth.common.security.keycloak.client;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHeaders;
import org.apache.http.message.BasicHeader;
import org.endeavourhealth.queuereader.casdoor.CasdoorServiceAuth;
import org.keycloak.representations.AccessTokenResponse;
import org.keycloak.representations.idm.UserRepresentation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * ===========================================================================================
 *  OVERRIDE of the class of the same name in org.endeavourhealth.common:security (1.81-SNAPSHOT).
 * ===========================================================================================
 *
 * <p>Keycloak is gone; services now accept Casdoor tokens. The Endeavour code the Queue Reader runs gets its
 * bearer tokens from this class:</p>
 * <ul>
 *     <li>transforms {@code UPRN.getUPRNToken} (UPRN API, config row {@code UPRN}),</li>
 *     <li>transforms {@code EmisCsvHelper} missing-code re-queue call to DDS-UI (config row {@code emis_config}),</li>
 *     <li>the {@code SD131testDdsuiBackendCall} and DDS-UI routines in this app.</li>
 * </ul>
 * <p>Each of them does {@code new KeycloakClient(url, realm, username, password, clientId).getToken().getToken()}.
 * This copy keeps the library's public API, but {@link #getToken()} returns the Queue Reader's <b>Casdoor service
 * token</b> ({@link CasdoorServiceAuth}, the service user in the {@code datasteward} config row). The Keycloak URL,
 * realm, username, password and client id passed in are no longer used to authenticate (they are still read
 * from those config rows by the callers, so the fields must still exist).</p>
 *
 * <p>The Queue Reader jar is built without the library copy of this class (src/assembly/jar-with-dependencies.xml);
 * {@code QueueReaderServices} refuses to start if the library copy is the one loaded.</p>
 *
 * <p>Not supported any more (they were Keycloak-only): {@link #getUserAccount()} (Keycloak account service) and
 * the Keycloak admin client ({@code KeycloakAdminClient}, used only by the {@code TestUserCache} routine).
 * {@link #logoutSession()} does nothing: there is no Keycloak session to end.</p>
 */
public class KeycloakClient {

    protected static final Logger LOG = LoggerFactory.getLogger(KeycloakClient.class);

    /** Marker checked by QueueReaderServices to prove this override is the class that got loaded. */
    private static final String VHP_OVERRIDE = "casdoor";

    private static volatile boolean loggedIgnoredSettings = false;

    private static KeycloakClient instance;
    private String baseUrl;
    private String realm;
    private String username;
    private String password;
    private String clientId;

    public KeycloakClient(String baseUrl, String realm, String username, String password, String clientId) {
        this.baseUrl = baseUrl;
        this.realm = realm;
        this.username = username;
        this.password = password;
        this.clientId = clientId;

        if (!loggedIgnoredSettings) {
            loggedIgnoredSettings = true;
            LOG.info("Keycloak settings (url {}, realm {}, user {}) are not used: tokens come from the Casdoor service user"
                    + " in the 'datasteward' config row", baseUrl, realm, username);
        }
    }

    public static void init(String baseUrl, String realm, String username, String password, String clientId) {
        instance = new KeycloakClient(baseUrl, realm, username, password, clientId);
    }

    public static KeycloakClient instance() {
        return instance;
    }

    /**
     * CHANGED: returns the Casdoor service token (cached and refreshed by {@link CasdoorServiceAuth}) wrapped in
     * the Keycloak response type the callers expect. Only {@code getToken()} / {@code getTokenType()} are set.
     */
    public synchronized AccessTokenResponse getToken() throws IOException {
        return getTokenInternal();
    }

    public Header getAuthorizationHeader() throws IOException {
        String token = getToken().getToken();
        return new BasicHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token);
    }

    /** CHANGED: nothing to do; Casdoor service tokens are not tied to a session that needs ending. */
    public void logoutSession() throws IOException {
        LOG.trace("logoutSession: nothing to do with Casdoor service tokens");
    }

    AccessTokenResponse getTokenInternal() throws IOException {
        String token;
        try {
            token = CasdoorServiceAuth.getInstance().getAccessToken();
        } catch (IOException ioe) {
            throw ioe;
        } catch (Exception ex) {
            //IllegalStateException if not configured, or the Casdoor call failing
            throw new IOException("Failed to get Casdoor service token: " + ex.getMessage(), ex);
        }

        AccessTokenResponse response = new AccessTokenResponse();
        response.setToken(token);
        response.setTokenType("Bearer");
        return response;
    }

    AccessTokenResponse refreshToken() throws IOException {
        //CasdoorServiceTokenProvider refreshes before expiry; just ask again
        return getTokenInternal();
    }

    public String getContent(HttpEntity entity) throws IOException {
        if (entity == null) return null;
        InputStream is = entity.getContent();
        try {
            ByteArrayOutputStream os = new ByteArrayOutputStream();
            int c;
            while ((c = is.read()) != -1) {
                os.write(c);
            }
            byte[] bytes = os.toByteArray();
            String data = new String(bytes);
            return data;
        } finally {
            try {
                is.close();
            } catch (IOException ignored) {

            }
        }
    }

    /** CHANGED: the Keycloak account service doesn't exist under Casdoor. */
    public UserRepresentation getUserAccount() throws IOException {
        throw new IOException("KeycloakClient.getUserAccount is not supported: Keycloak has been replaced by Casdoor");
    }
}
