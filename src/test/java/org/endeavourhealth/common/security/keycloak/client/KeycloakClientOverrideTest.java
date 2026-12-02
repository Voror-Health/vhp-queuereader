package org.endeavourhealth.common.security.keycloak.client;

import org.apache.http.Header;
import org.endeavourhealth.queuereader.casdoor.CasdoorServiceAuth;
import org.endeavourhealth.queuereader.casdoor.ServiceTokenProvider;
import org.endeavourhealth.transform.subscriber.UPRN;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The Queue Reader's KeycloakClient (not common security's) is the one loaded, and the library code that asks it
 * for a token gets the Casdoor service token.
 */
class KeycloakClientOverrideTest {

    private final AtomicInteger tokenRequests = new AtomicInteger();

    @AfterEach
    void reset() throws Exception {
        CasdoorServiceAuth.shutdown();
        setUprnClient(null);
    }

    private void installCasdoorToken(String token) {
        CasdoorServiceAuth.initialise(new ServiceTokenProvider() {
            @Override
            public String getAccessToken() {
                tokenRequests.incrementAndGet();
                return token;
            }

            @Override
            public void invalidate() {
            }
        });
    }

    @Test
    void overrideIsTheLoadedClass() throws Exception {
        assertNotNull(KeycloakClient.class.getDeclaredField("VHP_OVERRIDE"));
        String location = KeycloakClient.class.getProtectionDomain().getCodeSource().getLocation().toString();
        assertFalse(location.endsWith(".jar"), "KeycloakClient loaded from " + location);
    }

    @Test
    void getTokenReturnsCasdoorServiceToken() throws Exception {
        installCasdoorToken("casdoor-token");

        //the Keycloak settings the callers still pass in are not used
        KeycloakClient client = new KeycloakClient("https://old-keycloak/auth", "machine", "old-user", "old-pw", "eds-ui");

        assertEquals("casdoor-token", client.getToken().getToken());
        assertEquals("Bearer", client.getToken().getTokenType());
        Header header = client.getAuthorizationHeader();
        assertEquals("Authorization", header.getName());
        assertEquals("Bearer casdoor-token", header.getValue());
    }

    @Test
    void tokenIsFetchedEachTimeSoCasdoorProviderControlsCaching() throws Exception {
        installCasdoorToken("t");
        KeycloakClient client = new KeycloakClient("u", "r", "n", "p", "c");

        client.getToken();
        client.getToken();
        assertEquals(2, tokenRequests.get());
    }

    @Test
    void notConfiguredIsAnIOExceptionNamingTheConfigRow() {
        KeycloakClient client = new KeycloakClient("u", "r", "n", "p", "c");

        IOException ex = assertThrows(IOException.class, client::getToken);
        assertTrue(ex.getMessage().contains("datasteward"), ex.getMessage());
    }

    @Test
    void staticInitAndInstanceStillWork() throws Exception {
        installCasdoorToken("t2");
        KeycloakClient.init("u", "r", "n", "p", "c");
        assertEquals("t2", KeycloakClient.instance().getToken().getToken());
    }

    @Test
    void keycloakOnlyCallsAreRefusedOrNoOps() throws Exception {
        KeycloakClient client = new KeycloakClient("u", "r", "n", "p", "c");
        assertThrows(IOException.class, client::getUserAccount);
        client.logoutSession(); //no exception
    }

    /**
     * UPRN (transforms, unchanged library code) builds its token with
     * {@code new KeycloakClient(...).getToken().getToken()}. Run its private getUPRNToken() with a client already
     * in place (so it doesn't need the uprn config row) and check it ends up with the Casdoor token.
     */
    @Test
    void uprnTransformGetsCasdoorToken() throws Exception {
        installCasdoorToken("uprn-casdoor-token");
        setUprnClient(new KeycloakClient("https://old-keycloak/auth", "endeavour", "uprn-user", "pw", "uprn"));

        Method getUprnToken = UPRN.class.getDeclaredMethod("getUPRNToken");
        getUprnToken.setAccessible(true);
        assertEquals("uprn-casdoor-token", getUprnToken.invoke(null));
    }

    private static void setUprnClient(KeycloakClient client) throws Exception {
        Field f = UPRN.class.getDeclaredField("kcClient");
        f.setAccessible(true);
        f.set(null, client);
    }
}
