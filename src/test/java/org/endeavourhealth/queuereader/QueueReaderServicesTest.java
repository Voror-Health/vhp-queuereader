package org.endeavourhealth.queuereader;

import org.endeavourhealth.queuereader.casdoor.CasdoorServiceAuth;
import org.endeavourhealth.queuereader.datasteward.DataStewardClient;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class QueueReaderServicesTest {

    @Test
    void overridesAreTheLoadedClasses() {
        assertDoesNotThrow(QueueReaderServices::checkOverrides);
    }

    @Test
    void libraryCopyOfAnOverriddenClassStopsStartup() {
        //any class without the VHP_OVERRIDE marker stands in for the library copy
        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> QueueReaderServices.checkOverride(org.endeavourhealth.core.subscribers.PublisherHelper.class, "something"));
        assertTrue(ex.getMessage().contains("library copy"), ex.getMessage());
    }

    @Test
    void missingConfigDbDoesNotStopStartupButLeavesServicesUnset() {
        //surefire points CONFIG_JDBC_URL at an unreachable DB, so neither row can be read
        assertDoesNotThrow(QueueReaderServices::initialiseCasdoorAndDataSteward);
        assertFalse(CasdoorServiceAuth.isInitialised());
        assertThrows(IllegalStateException.class, DataStewardClient::getInstance);
    }
}
