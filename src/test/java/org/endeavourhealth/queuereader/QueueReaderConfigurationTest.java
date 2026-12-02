package org.endeavourhealth.queuereader;

import org.endeavourhealth.core.configuration.ConfigDeserialiser;
import org.endeavourhealth.core.configuration.PostToRestConfig;
import org.endeavourhealth.core.configuration.QueueReaderConfiguration;
import org.endeavourhealth.core.messaging.pipeline.PipelineProcessor;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Main reads the queue reader's config row (XML) with ConfigDeserialiser, which uses JAXB with schema validation
 * (QueueReaderConfiguration.xsd from eds-messaging-core). JAXB is no longer part of the JDK, so check that path
 * works on Java 21 with the jars this app bundles.
 */
class QueueReaderConfigurationTest {

    static final String INBOUND = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            + "<QueueReaderConfiguration>\n"
            + "    <Queue>EdsInbound-A</Queue>\n"
            + "    <Exclusive>false</Exclusive>\n"
            + "    <Pipeline>\n"
            + "        <MessageTransformInbound/>\n"
            + "        <DetermineRelevantProtocolIds/>\n"
            + "        <PostToRest>\n"
            + "            <SendHeaders>Content-Type,SenderLocalIdentifier</SendHeaders>\n"
            + "        </PostToRest>\n"
            + "    </Pipeline>\n"
            + "</QueueReaderConfiguration>\n";

    @Test
    void queueReaderConfigDeserialises() throws Exception {
        QueueReaderConfiguration config = ConfigDeserialiser.deserialise(INBOUND);

        assertEquals("EdsInbound-A", config.getQueue());
        assertEquals(Boolean.FALSE, config.isExclusive());

        List<?> components = config.getPipeline().getPipelineComponents();
        assertEquals(List.of("MessageTransformInboundConfig", "DetermineRelevantProtocolIdsConfig", "PostToRestConfig"),
                components.stream().map(c -> c.getClass().getSimpleName()).toList());
        assertEquals("Content-Type,SenderLocalIdentifier", ((PostToRestConfig) components.get(2)).getSendHeaders());

        //as RabbitConsumer does
        assertNotNull(new PipelineProcessor(config.getPipeline()));
    }

    @Test
    void invalidConfigIsRejectedBySchema() {
        String noQueue = INBOUND.replace("    <Queue>EdsInbound-A</Queue>\n", "");
        assertThrows(Exception.class, () -> ConfigDeserialiser.deserialise(noQueue));
    }
}
