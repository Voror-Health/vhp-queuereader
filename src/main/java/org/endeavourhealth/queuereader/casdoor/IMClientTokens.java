package org.endeavourhealth.queuereader.casdoor;

import org.endeavourhealth.im.client.auth.ServiceTokenProvider;

/**
 * Gives IMClient (vhp-information-model's client, used by the transforms) the Queue Reader's Casdoor service token
 * ({@link CasdoorServiceAuth}, the service user in the {@code datasteward} row), so the IM needs no service user of its
 * own in the {@code information-model}/{@code api-internal} row. That user needs the {@code vhp_im_client} role.
 *
 * <p>Looked up on every call, so it works whether {@link CasdoorServiceAuth} is set up before or after this is
 * installed; if it never is, each IM call fails with {@link CasdoorServiceAuth#getInstance()}'s message naming the
 * config rows.</p>
 */
public final class IMClientTokens implements ServiceTokenProvider {

    @Override
    public String getAccessToken() throws Exception {
        return CasdoorServiceAuth.getInstance().getAccessToken();
    }

    @Override
    public void invalidate() {
        if (CasdoorServiceAuth.isInitialised())
            CasdoorServiceAuth.getInstance().invalidate();
    }
}
