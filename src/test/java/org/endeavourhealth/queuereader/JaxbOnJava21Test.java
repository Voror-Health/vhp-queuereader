package org.endeavourhealth.queuereader;

import org.endeavourhealth.core.database.dal.admin.SystemHelper;
import org.endeavourhealth.core.xml.QueryDocument.LibraryItem;
import org.endeavourhealth.core.xml.QueryDocument.TechnicalInterface;
import org.endeavourhealth.core.xml.QueryDocumentSerializer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * OpenEnvelope matches the sender to a system by reading library items with JAXB (SystemHelper). The JAXB RI 2.3.0 that
 * common/transforms brings fails on Java 11+ (Unsafe.defineClass is gone), which surfaced as
 * "Failed to find or create system for service ...". This reads a system item the same way, on the test JDK (21).
 */
class JaxbOnJava21Test {

    //the EMIS test system from EDS/src/database/mySQL/admin/populate_schema.sql
    private static final String SYSTEM_ITEM = "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n"
            + "<libraryItem>\n"
            + "    <uuid>db8fa60e-08ff-4b61-ba4c-6170e6cb8df7</uuid>\n"
            + "    <name>EMIS Web Test</name>\n"
            + "    <description>EMIS Web Witness Test System</description>\n"
            + "    <folderUuid>82c7e37a-2d8d-4132-aca3-b25f3b497191</folderUuid>\n"
            + "    <system>\n"
            + "        <uuid>db8fa60e-08ff-4b61-ba4c-6170e6cb8df7</uuid>\n"
            + "        <name>EMIS Web Test</name>\n"
            + "        <technicalInterface>\n"
            + "            <uuid>58701738-5cae-4aaf-a375-31d4f4fdede9</uuid>\n"
            + "            <name>EmisExtractService</name>\n"
            + "            <frequency>Daily</frequency>\n"
            + "            <messageType>Patient Record</messageType>\n"
            + "            <messageFormat>EMISCSV</messageFormat>\n"
            + "            <messageFormatVersion>TestPack</messageFormatVersion>\n"
            + "        </technicalInterface>\n"
            + "    </system>\n"
            + "</libraryItem>\n";

    @Test
    void systemLibraryItemCanBeRead() throws Exception {
        LibraryItem item = QueryDocumentSerializer.readLibraryItemFromXml(SYSTEM_ITEM);
        TechnicalInterface ti = SystemHelper.getTechnicalInterface(item.getSystem());

        assertEquals("EMISCSV", ti.getMessageFormat());
        assertEquals("TestPack", ti.getMessageFormatVersion());
        assertEquals("58701738-5cae-4aaf-a375-31d4f4fdede9", ti.getUuid());
    }

    @Test
    void jaxbImplementationIsNot230() {
        //2.3.0 lives in jaxb-impl-2.3.0.jar / jaxb-core-2.3.0.jar
        String source = String.valueOf(com.sun.xml.bind.v2.ContextFactory.class.getProtectionDomain().getCodeSource().getLocation());
        assertFalse(source.contains("2.3.0"), "JAXB RI loaded from " + source);
    }
}
