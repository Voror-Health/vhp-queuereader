package org.endeavourhealth.core.queueing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.base.Strings;
import org.endeavourhealth.common.cache.ObjectMapperPool;
import org.endeavourhealth.common.config.ConfigManager;
import org.endeavourhealth.common.utility.ExpiringCache;
import org.endeavourhealth.common.utility.JsonSerializer;
import org.endeavourhealth.core.configuration.*;
import org.endeavourhealth.core.database.dal.DalProvider;
import org.endeavourhealth.core.database.dal.admin.ServiceDalI;
import org.endeavourhealth.core.database.dal.admin.models.Service;
import org.endeavourhealth.core.database.dal.audit.ExchangeBatchDalI;
import org.endeavourhealth.core.database.dal.audit.ExchangeDalI;
import org.endeavourhealth.core.database.dal.audit.models.Exchange;
import org.endeavourhealth.core.database.dal.audit.models.ExchangeBatch;
import org.endeavourhealth.core.database.dal.audit.models.ExchangeTransformAudit;
import org.endeavourhealth.core.database.dal.audit.models.HeaderKeys;
import org.endeavourhealth.core.database.dal.eds.PatientLinkDalI;
import org.endeavourhealth.core.database.dal.eds.PatientSearchDalI;
import org.endeavourhealth.core.database.dal.eds.models.PatientSearch;
import org.endeavourhealth.core.database.rdbms.ConnectionManager;
import org.endeavourhealth.core.fhirStorage.ServiceInterfaceEndpoint;
import org.endeavourhealth.core.messaging.pipeline.components.PostMessageToExchange;
import org.endeavourhealth.transform.common.AuditWriter;
import org.endeavourhealth.transform.common.ExchangeHelper;
import org.endeavourhealth.transform.common.ExchangePayloadFile;
import org.endeavourhealth.transform.common.TransformConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.ws.rs.BadRequestException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.*;
import java.util.stream.Collectors;

/**
 * VHP override of the Endeavour eds-messaging-core QueueHelper, copied unchanged from vhp-dds-ui (2026-12-15). In the
 * Queue Reader's fat jar it is the only copy (src/assembly/jar-with-dependencies.xml), and QueueReaderServices checks its
 * VHP_OVERRIDE marker at start-up. Without it the SubscriberFullLoad command and the other routines that queue exchanges
 * fail on systems whose exchanges are called Vhp*. The original note follows.
 * Copied from endeavour/EDS/src/eds-messaging-core (vor-sync, identical
 * bytecode to the eds-messaging-core-1.0-SNAPSHOT jar in use) and changed in one respect only:
 *
 * the library hard-codes the RabbitMQ exchange names as EdsInbound/EdsProtocol/EdsTransform/EdsSubscriber, and
 * findExchangeConfig only accepts a PostMessageToExchange whose Exchange is exactly that name. The VHP config
 * (messaging-api api-configuration, queue reader pipelines) posts to VhpInbound/VhpProtocol/..., so DDS-UI's
 * "Post to exchange" failed with "Failed to find PostMessageToExchange config details for exchange INBOUND".
 * Here each ExchangeName accepts any exchange whose name contains its stage word (.*Inbound.*, see ExchangeName.matches
 * and chooseExchangeConfig; the routings config row breaks ties). getName() still returns the Eds*
 * name, because exchange event text ("Manually pushed into EdsInbound exchange") is matched on by OpenEnvelope and
 * routines. The exchange actually posted to is whatever the matched config names (e.g. VhpInbound).
 */
public class QueueHelper {
    private static final Logger LOG = LoggerFactory.getLogger(QueueHelper.class);

    /** Marker checked by QueueReaderServices to prove this override is the class that got loaded. */
    private static final String VHP_OVERRIDE = "exchange names";

    public enum ProtocolAction {
        BULK_DELETE("BulkDelete"),
        BULK_REFRESH("BulkRefresh"),
        BULK_QUICK_REFRESH("QuickRefresh"),
        DELTA("Delta");

        private String name = null;

        public String getName() {
            return this.name;
        }

        private ProtocolAction(String name) {
            this.name = name;
        }

        public static ProtocolAction fromName(String s) {
            for (ProtocolAction n: values()) {
                if (n.getName().equalsIgnoreCase(s)) {
                    return n;
                }
            }
            throw new IllegalArgumentException("Unknown exchange name [" + s + "]");
        }
    }


    public enum ExchangeName {
        INBOUND("EdsInbound"),
        PROTOCOL("EdsProtocol"),
        TRANSFORM("EdsTransform"),
        SUBSCRIBER("EdsSubscriber");

        private String name = null;

        public String getName() {
            return this.name;
        }

        private ExchangeName(String name) {
            this.name = name;
        }

        /**
         * VHP: accepts the Endeavour name (EdsInbound), the VHP name (VhpInbound) or any other exchange name that
         * contains exactly one stage word (Inbound, Protocol, Transform, Subscriber), ignoring case.
         */
        public static ExchangeName fromName(String s) {
            for (ExchangeName n: values()) {
                if (n.isStandardName(s)) {
                    return n;
                }
            }
            ExchangeName found = null;
            for (ExchangeName n: values()) {
                if (n.matches(s)) {
                    if (found != null) {
                        throw new IllegalArgumentException("Ambiguous exchange name [" + s + "]: matches both "
                                + found.getStage() + " and " + n.getStage());
                    }
                    found = n;
                }
            }
            if (found != null) {
                return found;
            }
            throw new IllegalArgumentException("Unknown exchange name [" + s + "]");
        }

        /**
         * VHP: the stage word in the exchange name (Inbound, Protocol, Transform, Subscriber).
         */
        String getStage() {
            return name.substring(ENDEAVOUR_PREFIX.length());
        }

        /**
         * VHP: true if the given RabbitMQ exchange name is this exchange under its Endeavour name (EdsInbound) or its
         * VHP name (VhpInbound), ignoring case.
         */
        boolean isStandardName(String exchange) {
            return exchange != null
                    && (name.equalsIgnoreCase(exchange) || (VHP_PREFIX + getStage()).equalsIgnoreCase(exchange));
        }

        /**
         * VHP: true if the given RabbitMQ exchange name is for this stage: it matches .*Inbound.* (etc., ignoring case),
         * and isn't a dead-letter exchange or queue (-DLE, -DLQ).
         */
        boolean matches(String exchange) {
            if (exchange == null) {
                return false;
            }
            String lower = exchange.toLowerCase(Locale.ROOT);
            if (lower.endsWith("-dle") || lower.endsWith("-dlq")) {
                return false;
            }
            return lower.contains(getStage().toLowerCase(Locale.ROOT));
        }
    }

    //VHP: the Endeavour exchange names all start with this; VHP replaced it with "Vhp"
    private static final String ENDEAVOUR_PREFIX = "Eds";
    private static final String VHP_PREFIX = "Vhp";

    private static ExpiringCache<ExchangeName, PostMessageToExchangeConfig> configCache = new ExpiringCache<>(1000L * 60L * 5L);


    public static void postToExchange(List<UUID> exchangeIds, ExchangeName exchangeName, Set<String> specificSubscriberConfigNames, String reason) throws Exception {
        postToExchange(exchangeIds, exchangeName, specificSubscriberConfigNames, reason, null, null);
    }

    public static void postToExchange(List<UUID> exchangeIds, ExchangeName exchangeName, Set<String> specificSubscriberConfigNames, String reason, Set<String> fileTypesToFilterOn,
                                      Map<String, String> additionalHeaders) throws Exception {

        PostMessageToExchangeConfig exchangeConfig = findExchangeConfig(exchangeName);

        if (exchangeIds.isEmpty()) {
            return;
        }

        for (int i=0; i<exchangeIds.size(); i++) {

            UUID exchangeId = exchangeIds.get(i);
            Exchange exchange = AuditWriter.readExchange(exchangeId);

            //if flagged to prevent queueing, then skip it
            if (!ExchangeHelper.isAllowRequeueing(exchange)) {
                LOG.debug("Skipping exchange " + exchange.getId() + " as flagged to not be queued");
                continue;
            }

            String exchangeEventStr = "Manually pushed into " + exchangeName.getName() + " exchange";
            if (!Strings.isNullOrEmpty(reason)) {
                exchangeEventStr += " (" + reason + ")";
            }

            //to make sure the latest setup applies, re-calculate the protocols that apply to this exchange
            if (specificSubscriberConfigNames != null
                    && !specificSubscriberConfigNames.isEmpty()) {
                String[] arr = specificSubscriberConfigNames.toArray(new String[]{});
                exchange.setHeaderAsStringArray(HeaderKeys.SubscriberConfigNames, arr);

            } else {
                //probably not required to remove the header, since it won't be set, but can't hurt
                exchange.getHeaders().remove(HeaderKeys.SubscriberConfigNames);
            }

            //if we have any additional headers, add them
            if (additionalHeaders != null) {
                for (String headerKey: additionalHeaders.keySet()) {
                    String value = additionalHeaders.get(headerKey);
                    exchange.setHeader(headerKey, value);
                }
            }

            //apply any filtering on file type
            if (fileTypesToFilterOn != null) {
                exchangeEventStr += filterOnFileTypes(fileTypesToFilterOn, exchange);
            }

            //work out what multicast header we need
            String multicastHeader = exchangeConfig.getMulticastHeader();
            if (!Strings.isNullOrEmpty(multicastHeader)) {
                if (exchange.getHeader(multicastHeader) == null) {
                    populateMulticastHeader(exchange, multicastHeader);
                }
            }

            //re-post back into Rabbit using the same pipeline component as used by the messaging API
            PostMessageToExchange component = new PostMessageToExchange(exchangeConfig);
            if (component.postToRabbit(exchange)) { //some exchanges can't be re-queued

                //write an event for the exchange, so we can see this happened
                AuditWriter.writeExchangeEvent(exchange, exchangeEventStr);

                //if pushed into the Inbound queue, and it previously had an error in there, mark it as resubmitted
                //LOG.trace("Posting " + exchange.getId() + " into exchange [" + exchangeName + "] for service " + exchange.getServiceId() + " and system " + exchange.getSystemId());
                if (exchangeName == ExchangeName.INBOUND) { //difference case used on different servers

                    UUID serviceId = exchange.getServiceId();
                    UUID systemId = exchange.getSystemId();

                    ExchangeDalI auditRepository = DalProvider.factoryExchangeDal();
                    ExchangeTransformAudit audit = auditRepository.getMostRecentExchangeTransform(serviceId, systemId, exchangeId);
                    //LOG.trace("Is inbound exchange and found audit " + audit);
                    if (audit != null && !audit.isResubmitted()) {
                        audit.setResubmitted(true);
                        auditRepository.save(audit);
                        //LOG.trace("Audit set to resubmitted = true");
                    }
                }
            }

            if (i % 1000 == 0) {
                LOG.info("Posted " + (i+1) + " / " + exchangeIds.size() + " exchanges to " + exchangeName);
            }
        }
    }

    private static String filterOnFileTypes(Set<String> fileTypesToFilterOn, Exchange exchange) {

        if (fileTypesToFilterOn == null
                || fileTypesToFilterOn.isEmpty()) {
            return "";
        }

        List<ExchangePayloadFile> filteredFiles = new ArrayList<>();

        List<ExchangePayloadFile> files = ExchangeHelper.parseExchangeBody(exchange.getBody(), false);
        for (ExchangePayloadFile file: files) {
            String fileType = file.getType();
            if (fileTypesToFilterOn.contains(fileType)) {
                filteredFiles.add(file);
            }
        }

        String newBody = JsonSerializer.serialize(filteredFiles);
        exchange.setBody(newBody);

        //return a desc of what we've done
        List<String> list = new ArrayList<>(fileTypesToFilterOn);
        list.sort(((o1, o2) -> o1.compareToIgnoreCase(o2)));
        return "\nFiltered on file types:\n" + String.join("\n", list);
    }

    private static void auditSkippingExchange(Exchange exchange) throws Exception {

        LOG.info("Filtering exchange " + exchange.getId() + " just to do patient file because it's a Left & Dead exchange");
        //LOG.info("Skipping exchange " + exchange.getId() + " because it's a Left & Dead exchange");
        //AuditWriter.writeExchangeEvent(exchange.getId(), "Skipped re-queueing because Left & Dead exchange");

        //write to audit table so we can find out
        Connection connection = ConnectionManager.getAuditConnection();
        PreparedStatement ps = null;
        try {
            String sql = "INSERT INTO skipped_exchanges_left_and_dead VALUES (?, ?, ?, ?, ?)";
            ps = connection.prepareStatement(sql);

            int col = 1;
            ps.setString(col++, exchange.getServiceId().toString());
            ps.setString(col++, exchange.getSystemId().toString());
            ps.setString(col++, exchange.getId().toString());
            ps.setTimestamp(col++, new java.sql.Timestamp(exchange.getHeaderAsDate(HeaderKeys.DataDate).getTime()));
            ps.setTimestamp(col++, new java.sql.Timestamp(new Date().getTime()));

            ps.executeUpdate();
            connection.commit();

        } finally {
            if (ps != null) {
                ps.close();
            }
            connection.close();
        }
    }


    private static void populateMulticastHeader(Exchange exchange, String multicastHeader) throws Exception {

        UUID exchangeUuid = exchange.getId();
        ExchangeBatchDalI exchangeBatchRepository = DalProvider.factoryExchangeBatchDal();
        List<ExchangeBatch> batches = exchangeBatchRepository.retrieveForExchangeId(exchangeUuid);

        if (multicastHeader.equalsIgnoreCase(HeaderKeys.BatchIdsJson)) {

            List<UUID> batchUuids = batches
                    .stream()
                    .map(t -> t.getBatchId())
                    .collect(Collectors.toList());
            try {
                String batchUuidsStr = ObjectMapperPool.getInstance().writeValueAsString(batchUuids.toArray());
                exchange.setHeader(HeaderKeys.BatchIdsJson, batchUuidsStr);

            } catch (JsonProcessingException e) {
                LOG.error("Failed to populate batch IDs for exchange " + exchangeUuid, e);
            }

        } else if (multicastHeader.equalsIgnoreCase(HeaderKeys.TransformBatch)) {

            //this is hit if we're trying to post into the transform queues, which we don't do, so removing to simplify
            throw new BadRequestException("Mutlicasting using transform batch not supported");

            /*List<TransformBatch> transformBatches = new ArrayList<>();

            String[] protocolIds = exchange.getHeaderAsStringArray(HeaderKeys.ProtocolIds);
            UUID serviceId = exchange.getHeaderAsUuid(HeaderKeys.SenderServiceUuid);

            for (String protocolId: protocolIds) {

                UUID protocolUuid = UUID.fromString(protocolId);
                LibraryItem libraryItem = LibraryRepositoryHelper.getLibraryItem(protocolUuid);
                List<ServiceContract> subscribers = libraryItem
                        .getProtocol()
                        .getServiceContract()
                        .stream()
                        .filter(sc -> sc.getType().equals(ServiceContractType.SUBSCRIBER))
                        .collect(Collectors.toList());

                //if there's no subscribers on this protocol, just skip it
                if (subscribers.isEmpty()) {
                    continue;
                }

                for (ExchangeBatch batch: batches) {

                    String batchId = batch.getBatchId().toString();
                    Map<ResourceType, List<UUID>> filteredResources = RunDataDistributionProtocols.filterResources(serviceId, libraryItem.getProtocol(), batchId);
                    if (filteredResources.isEmpty()) {
                        continue;
                    }

                    //the only bit of data we can populate is the batch ID
                    TransformBatch transformBatch = new TransformBatch();
                    transformBatch.setBatchId(batch.getBatchId());
                    transformBatch.setProtocolId(UUID.fromString(protocolId));
                    transformBatch.setSubscribers(subscribers);
                    transformBatch.setResourceIds(filteredResources);

                    transformBatches.add(transformBatch);
                }
            }

            try {
                String transformBatchesJson = ObjectMapperPool.getInstance().writeValueAsString(transformBatches);
                exchange.setHeader(HeaderKeys.TransformBatch, transformBatchesJson);

            } catch (JsonProcessingException e) {
                LOG.error("Failed to populate batch IDs for exchange " + exchangeUuid, e);
            }*/

        } else if (multicastHeader.equalsIgnoreCase(HeaderKeys.SubscriberBatch)) {

            throw new BadRequestException("Mutlicasting using subscriber batch not supported");

        } else {
            throw new BadRequestException("Unsupported multicast header: " + multicastHeader);
        }

    }

    public static PostMessageToExchangeConfig findExchangeConfig(ExchangeName exchangeName) throws Exception {

        PostMessageToExchangeConfig config = configCache.get(exchangeName);
        if (config != null) {
            return config;
        }

        //VHP: the library took the first PostMessageToExchange whose Exchange was exactly EdsInbound (etc.). Here every
        //PostMessageToExchange in the messaging API and queue reader pipelines is collected, and chooseExchangeConfig
        //picks the one for this stage by name pattern (.*Inbound.*), using the routings config row to break ties
        List<PostMessageToExchangeConfig> candidates = new ArrayList<>();

        //messaging API config first
        String messagingApiConfigXml = ConfigManager.getConfiguration("api-configuration", "messaging-api");
        if (!Strings.isNullOrEmpty(messagingApiConfigXml)) {
            candidates.addAll(findExchangeConfigs(messagingApiConfigXml));
        }

        //then all Queue Reader app configs, in config_id order so the choice doesn't depend on map order
        Map<String, String> queueReadConfigs = ConfigManager.getConfigurations("queuereader");
        if (queueReadConfigs != null) {
            for (String configId : new TreeMap<>(queueReadConfigs).keySet()) {
                String queueReaderConfigXml = queueReadConfigs.get(configId);

                //the transform common config record is JSON, and trying to parse JSON as XML results
                //in confusing logging to console (which seems impossible to turn off),
                //saying "[Fatal Error] :1:1: Content is not allowed in prolog"
                //So avoid confusion by not even trying with them
                if (queueReaderConfigXml == null || queueReaderConfigXml.trim().startsWith("{") || queueReaderConfigXml.trim().startsWith("[")) {
                    continue;
                }

                candidates.addAll(findExchangeConfigs(queueReaderConfigXml));
            }
        }

        config = chooseExchangeConfig(candidates, exchangeName, readRoutingExchangeNames());
        configCache.put(exchangeName, config);
        LOG.info("Exchange " + exchangeName + " posts to RabbitMQ exchange " + config.getExchange());
        return config;
    }

    /**
     * VHP: picks the PostMessageToExchange for the given stage from all those found in the config, in this order:
     * 1. one whose exchange is the standard name (EdsInbound or VhpInbound);
     * 2. otherwise one whose exchange matches .*Inbound.* (ignoring case), if they all name the same exchange;
     * 3. if several different exchanges match, the one that is also an exchangeName in the routings config row.
     * Throws a BadRequestException if there is none, or if the choice is still ambiguous.
     */
    static PostMessageToExchangeConfig chooseExchangeConfig(List<PostMessageToExchangeConfig> candidates, ExchangeName exchangeName,
                                                           Set<String> routingExchangeNames) {

        List<PostMessageToExchangeConfig> matching = new ArrayList<>();
        for (PostMessageToExchangeConfig c: candidates) {
            if (c != null && exchangeName.matches(c.getExchange())) {
                matching.add(c);
            }
        }

        if (matching.isEmpty()) {
            throw new BadRequestException("Failed to find PostMessageToExchange config details for exchange " + exchangeName
                    + " (an exchange whose name contains " + exchangeName.getStage()
                    + " in the messaging-api api-configuration PostMessageAsync pipeline or a queuereader pipeline)");
        }

        for (PostMessageToExchangeConfig c: matching) {
            if (exchangeName.isStandardName(c.getExchange())) {
                return c;
            }
        }

        Set<String> names = distinctExchangeNames(matching);
        if (names.size() == 1) {
            return matching.get(0);
        }

        if (routingExchangeNames != null && !routingExchangeNames.isEmpty()) {
            List<PostMessageToExchangeConfig> routed = new ArrayList<>();
            for (PostMessageToExchangeConfig c: matching) {
                for (String r: routingExchangeNames) {
                    if (r != null && r.equalsIgnoreCase(c.getExchange())) {
                        routed.add(c);
                        break;
                    }
                }
            }
            if (!routed.isEmpty() && distinctExchangeNames(routed).size() == 1) {
                return routed.get(0);
            }
        }

        throw new BadRequestException("More than one exchange for " + exchangeName + " in the pipeline config " + names
                + " and the routings config row doesn't single one out");
    }

    private static Set<String> distinctExchangeNames(List<PostMessageToExchangeConfig> configs) {
        Set<String> ret = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (PostMessageToExchangeConfig c: configs) {
            ret.add(c.getExchange());
        }
        return ret;
    }

    /**
     * VHP: the exchangeName of each route in the routings config row (the RabbitMQ routing table DDS-UI maintains).
     * Empty if the row is missing or can't be read.
     */
    private static Set<String> readRoutingExchangeNames() {
        Set<String> ret = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        try {
            String json = ConfigManager.getConfiguration("routings");
            if (!Strings.isNullOrEmpty(json)) {
                ret.addAll(parseRoutingExchangeNames(json));
            }
        } catch (Exception ex) {
            LOG.warn("Could not read the routings config row: " + ex.getMessage());
        }
        return ret;
    }

    static Set<String> parseRoutingExchangeNames(String routingsJson) throws Exception {
        Set<String> ret = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        com.fasterxml.jackson.databind.JsonNode root = ObjectMapperPool.getInstance().readTree(routingsJson);
        if (root != null && root.isArray()) {
            for (com.fasterxml.jackson.databind.JsonNode route: root) {
                com.fasterxml.jackson.databind.JsonNode name = route.get("exchangeName");
                if (name != null && !Strings.isNullOrEmpty(name.asText())) {
                    ret.add(name.asText());
                }
            }
        }
        return ret;
    }

    /**
     * VHP: was findExchangeConfig(String, ExchangeName), which returned the first exact match; now returns every
     * PostMessageToExchange in the pipeline, for chooseExchangeConfig.
     */
    static List<PostMessageToExchangeConfig> findExchangeConfigs(String configXml) {

        List<PostMessageToExchangeConfig> ret = new ArrayList<>();
        Pipeline pipeline = null;

        //the config XML may be one of two serialised classes, so we use a try/catch to safely try both if necessary
        try {
            ApiConfiguration config = ConfigWrapper.deserialise(configXml);
            //LOG.debug("Deserialised as messaging API XML");
            ApiConfiguration.PostMessageAsync postConfig = config.getPostMessageAsync();
            pipeline = postConfig.getPipeline();

        } catch (Exception ex) {

            try {
                QueueReaderConfiguration configuration = ConfigDeserialiser.deserialise(configXml);
                //LOG.debug("Deserialised as Queue Reader XML");
                pipeline = configuration.getPipeline();

            } catch (Exception ex2) {
                //we also have some non-XML config records in there, so we'll get another exception for them
                return ret;
            }
        }

        if (pipeline == null || pipeline.getPipelineComponents() == null) {
            return ret;
        }

        for (ComponentConfig comp: pipeline.getPipelineComponents()) {
            if (comp instanceof PostMessageToExchangeConfig) {
                ret.add((PostMessageToExchangeConfig)comp);
            }
        }

        return ret;

        /*return pipeline
                .getPipelineComponents()
                .stream()
                .filter(t -> t instanceof PostMessageToExchangeConfig)
                .map(t -> (PostMessageToExchangeConfig)t)
                .filter(t -> t.getExchange().equalsIgnoreCase(exchangeName))
                .collect(StreamExtension.singleOrNullCollector());*/
    }

    /**
     *
     */
    public static void queueUpFullServiceForPopulatingSubscriber(UUID serviceId, boolean isBulkDelete, boolean isBulkRefresh, boolean doAdminResources,
                                                                 Set<String> subscriberConfigNames, String reason) throws Exception {
        //find all patients
        PatientSearchDalI patientSearchDal = DalProvider.factoryPatientSearchDal();
        List<UUID> patientUuids = patientSearchDal.getPatientIds(serviceId, true); //INCLUDE deleted patients too

        //if we're not doing admin resources and there's no patients, there's nothing for us to do
        if (patientUuids.isEmpty()
                && !doAdminResources) {
            LOG.warn("Skipping queuing for " + serviceId + " has no patients found and not doing admin resources");
            return;
        }

        queueUpPatientsForSubscriberTransform(serviceId, isBulkDelete, isBulkRefresh, doAdminResources, subscriberConfigNames, patientUuids, reason);
    }


    /**
     * creates a "dummy" exchange and an exchange_batch for each patient and injects into the protocol queue
     * that will cause all resources for each patient to be transformed
     *
     * NOTE: the patientUuids list may be empty if we just want to send admin data through - this is OK
     */
    public static void queueUpPatientsForSubscriberTransform(UUID serviceId, boolean isBulkDelete, boolean isBulkRefresh, boolean doAdminResources,
                                                                 Set<String> specificSubscriberConfigNames, List<UUID> patientUuids, String reason) throws Exception {

        if (isBulkDelete && isBulkRefresh) {
            throw new Exception("Cannot both bulk delete and refresh");
        }

        if (patientUuids.isEmpty() && !doAdminResources) {
            throw new Exception("Not passed in any patients and not doing admin resources");
        }

        //routing requires a source system name and this tells us it's this special case
        ProtocolAction subscriberAction = null;
        if (isBulkDelete) {
            //tell transform to delete all data for all patients
            subscriberAction = ProtocolAction.BULK_DELETE;

        } else if (isBulkRefresh) {
            //tell transform to recalculate cohort send all data for patients in cohort and delete all data for those not in cohort
            subscriberAction = ProtocolAction.BULK_REFRESH;

        } else {
            //tell transform to recalculate cohort send/delete all data for patients where inclusion has changed
            subscriberAction = ProtocolAction.BULK_QUICK_REFRESH;
        }

        ServiceDalI serviceDal = DalProvider.factoryServiceDal();
        Service service = serviceDal.getById(serviceId);

        String specificSubscriberConfigNamesStr = null;
        if (specificSubscriberConfigNames == null
                || specificSubscriberConfigNames.isEmpty()) {
            specificSubscriberConfigNamesStr = "all subscribers";
        } else {
            specificSubscriberConfigNamesStr = String.join(", ", specificSubscriberConfigNames);
        }

        LOG.info("" + subscriberAction + " subscriber for " + patientUuids.size() + " patients at " + service.getName() + " " + service.getLocalId() + " and subscriber " + specificSubscriberConfigNamesStr);

        //create a new "dummy" exchange which we need to get anything sent through the pipeline
        String bodyJson = JsonSerializer.serialize(new ArrayList<ExchangePayloadFile>());

        String odsCode = service.getLocalId();

        boolean postedToRabbit = false;



        List<UUID> systemIds = findSystemIds(service);
        for (UUID systemId: systemIds) {
            LOG.debug("Doing system ID " + systemId);

            //work out software string from past exchanges
            String softwareKey = findSoftwareKey(service.getId(), systemId);

            Exchange exchange = new Exchange();
            exchange.setId(UUID.randomUUID());
            exchange.setBody(bodyJson);
            exchange.setTimestamp(new Date());
            exchange.setHeaders(new HashMap<>());
            exchange.setHeaderAsUuid(HeaderKeys.SenderServiceUuid, serviceId);
            exchange.setHeader(HeaderKeys.SenderLocalIdentifier, odsCode);
            exchange.setHeaderAsUuid(HeaderKeys.SenderSystemUuid, systemId);
            exchange.setHeader(HeaderKeys.SourceSystem, softwareKey);
            exchange.setHeader(HeaderKeys.ProtocolAction, subscriberAction.getName());
            exchange.setServiceId(serviceId);
            exchange.setSystemId(systemId);

            String eventDesc = "Manually created exchange to " + subscriberAction + " for " + patientUuids.size() + " patients in subscriber " + specificSubscriberConfigNamesStr;
            if (!Strings.isNullOrEmpty(reason)) {
                eventDesc += " (" + reason + ")";
            }

            //LOG.info("Saving exchange");
            AuditWriter.writeExchange(exchange);
            AuditWriter.writeExchangeEvent(exchange, eventDesc);

            //for audit purposes, we create an exchange per systemId, but only need to post one to Rabbit to do the work
            if (!postedToRabbit) {
                postedToRabbit = true;

                //LOG.info("Creating exchange batches for " + patientUuids.size() + " patients");
                LOG.debug("Creating exchange baches for new exchange " + exchange.getId() + " and " + patientUuids.size() + " patients");
                createExchangeBatches(exchange, patientUuids, doAdminResources);

                //post to InboundQueue
                LOG.debug("Posting to protocol queue");
                List<UUID> exchangeIds = new ArrayList<>();
                exchangeIds.add(exchange.getId());
                //QueueHelper.postToExchange(exchangeIds, EXCHANGE_PROTOCOL, specificProtocolId, false, null);

                QueueHelper.postToExchange(exchangeIds, ExchangeName.PROTOCOL, specificSubscriberConfigNames, reason, null, null);

                LOG.info("Exchange posted to protocol queue");

            } else {
                LOG.info("Not posting to Rabbit as already done that for another system");
            }

            //set this header key to prevent re-queuing
            exchange.setHeaderAsBoolean(HeaderKeys.AllowQueueing, Boolean.FALSE); //don't allow this to be re-queued
            AuditWriter.writeExchange(exchange);
        }
    }

    /**
     * finds the software string used by a service and system
     */
    private static String findSoftwareKey(UUID serviceId, UUID systemId) throws Exception {

        //to find the software key, we need to look back at past exchanges, so try looking only at the most
        //recent and only hit the DB for more if necessary
        String key = findSoftwareKey(serviceId, systemId, 1);
        if (!Strings.isNullOrEmpty(key)) {
            return key;
        }

        key = findSoftwareKey(serviceId, systemId, 100);
        if (!Strings.isNullOrEmpty(key)) {
            return key;
        }

        throw new Exception("Failed to find software from last five exchanges for service " + serviceId + " and system " + systemId);
    }

    private static String findSoftwareKey(UUID serviceId, UUID systemId, int checkNumber) throws Exception {
        ExchangeDalI dal = DalProvider.factoryExchangeDal();

        List<Exchange> exchanges = dal.getExchangesByService(serviceId, systemId, checkNumber);
        if (exchanges.isEmpty()) {
            throw new Exception("Failed to find exchange for service " + serviceId + " and system " + systemId);
        }

        for (Exchange exchange: exchanges) {

            //if can't be queued, ignore it
            Boolean allowQueueing = exchange.getHeaderAsBoolean(HeaderKeys.AllowQueueing);
            if (allowQueueing != null
                    && !allowQueueing.booleanValue()) {
                continue;
            }

            String software = exchange.getHeader(HeaderKeys.SourceSystem);
            if (!Strings.isNullOrEmpty(software)) {
                return software;
            }
        }

        return null;
    }

    private static void createExchangeBatches(Exchange exchange, List<UUID> patientUuids, boolean createAdminBatch) throws Exception {

        ExchangeBatchDalI exchangeBatchDal = DalProvider.factoryExchangeBatchDal();
        List<ExchangeBatch> batches = new ArrayList<>();
        int done = 0;

        if (createAdminBatch) {
            batches.add(createBatch(exchange, null));
            done ++;
        }

        for (UUID patientId: patientUuids) {
            batches.add(createBatch(exchange, patientId));
            done ++;

            if (batches.size() >= TransformConfig.instance().getResourceSaveBatchSize()) {
                exchangeBatchDal.save(batches);
                batches.clear();
            }

            if (done % 1000 == 0) {
                LOG.debug("Done " + done + " of " + patientUuids.size());
            }
        }

        if (!batches.isEmpty()) {
            exchangeBatchDal.save(batches);
            batches.clear();
        }
    }

    private static ExchangeBatch createBatch(Exchange exchange, UUID patientId) {
        ExchangeBatch b = new ExchangeBatch();
        b.setExchangeId(exchange.getId());
        b.setNeedsSaving(true);
        b.setBatchId(UUID.randomUUID());
        b.setInsertedAt(new Date());
        b.setEdsPatientId(patientId);

        return b;
    }

    /**
     * creates a "dummy" exchange and injects into the inbound queue which gets routed to a special
     * inbound transform that will delete all data
     */
    public static void queueUpFullServiceForDeleteAllFhirData(UUID serviceId) throws Exception {

        ServiceDalI serviceDal = DalProvider.factoryServiceDal();
        Service service = serviceDal.getById(serviceId);

        LOG.info("Queuing up bulk delete for " + service.getName() + " " + service.getLocalId());

        boolean postedToRabbit = false;

        List<UUID> systemIds = findSystemIds(service);
        for (UUID systemId: systemIds) {
            LOG.debug("Doing system ID " + systemId);

            //find all patients
            /*LOG.info("Looking for patients at " + serviceId);
            PatientSearchDalI patientSearchDal = DalProvider.factoryPatientSearchDal();
            List<UUID> patientUuids = patientSearchDal.getPatientIds(serviceId);
            LOG.info("Found " + patientUuids.size() + " for service " + serviceId);*/

            //create a new "dummy" exchange which we need to get anything sent through the pipeline
            String bodyJson = JsonSerializer.serialize(new ArrayList<ExchangePayloadFile>());
            String odsCode = service.getLocalId();

            Exchange exchange = new Exchange();
            exchange.setId(UUID.randomUUID());
            exchange.setBody(bodyJson);
            exchange.setTimestamp(new Date());
            exchange.setHeaders(new HashMap<>());
            exchange.setHeaderAsUuid(HeaderKeys.SenderServiceUuid, serviceId);
            exchange.setHeader(HeaderKeys.SenderLocalIdentifier, odsCode);
            exchange.setHeaderAsUuid(HeaderKeys.SenderSystemUuid, systemId);
            exchange.setHeader(HeaderKeys.SourceSystem, MessageFormat.DUMMY_SENDER_SOFTWARE_FOR_BULK_DELETE); //routing requires a source system name and this tells us it's this special case
            exchange.setServiceId(serviceId);
            exchange.setSystemId(systemId);

            LOG.info("Saving exchange");
            AuditWriter.writeExchange(exchange);
            AuditWriter.writeExchangeEvent(exchange, "Manually created exchange to delete FHIR data");
            //AuditWriter.writeExchangeEvent(exchange, "NOTE: ANY ATTEMPT TO RE-QUEUE THIS EXCHANGE WILL BE IGNORED");

            //for audit purposes, we create an exchange per systemId, but only need to post one to Rabbit to do the work
            if (!postedToRabbit) {
                postedToRabbit = true;

                //post to InboundQueue
                LOG.info("Posting to inbound queue");
                List<UUID> exchangeIds = new ArrayList<>();
                exchangeIds.add(exchange.getId());
                postToExchange(exchangeIds, ExchangeName.INBOUND, null, null);
                LOG.info("Exchange posted to inbound queue");

            } else {
                LOG.info("Not posting exchange as already posted one for another system");
            }

            //set this header key to prevent re-queuing
            exchange.setHeaderAsBoolean(HeaderKeys.AllowQueueing, new Boolean(false)); //don't allow this to be re-queued
            AuditWriter.writeExchange(exchange);

        }
    }

    private static List<UUID> findSystemIds(Service service) throws Exception {

        List<UUID> ret = new ArrayList<>();

        List<ServiceInterfaceEndpoint> endpoints = null;
        try {
            endpoints = service.getEndpointsList();
            for (ServiceInterfaceEndpoint endpoint : endpoints) {
                String endPointStr = endpoint.getEndpoint();

                //this should only find PUBLISHER system IDs
                if (endPointStr.equals(ServiceInterfaceEndpoint.STATUS_NORMAL)
                        || endPointStr.equals(ServiceInterfaceEndpoint.STATUS_DRAFT)
                        || endPointStr.equals(ServiceInterfaceEndpoint.STATUS_AUTO_FAIL)
                        || endPointStr.equals(ServiceInterfaceEndpoint.STATUS_BULK_PROCESSING)) {

                    UUID endpointSystemId = endpoint.getSystemUuid();
                    ret.add(endpointSystemId);
                }
            }
        } catch (Exception e) {
            throw new Exception("Failed to process endpoints from service " + service.getId());
        }

        return ret;
    }

    /**
     * takes a list of patient IDs and groups them by service and queues them up for all relevant subscriber transforms
     */
    public static void queueUpPatientsForSubscriberTransform(List<UUID> patientIds, boolean isBulkDelete, boolean isBulkRefresh, boolean doAdminResources,
                                                             String reason, Set<String> specificSubscriberConfigNames) throws Exception {

        //find service for each one
        Map<UUID, List<UUID>> hmPatientByService = new HashMap<>();

        PatientSearchDalI patientSearchDal = DalProvider.factoryPatientSearchDal();
        PatientLinkDalI patientLinkDal = DalProvider.factoryPatientLinkDal();

        for (UUID patientId: patientIds) {

            UUID serviceId = null;

            PatientSearch ps = patientSearchDal.searchByPatientId(patientId);
            if (ps != null) {
                serviceId = ps.getServiceId();

            } else {
                //if deleted, the patient search record will be null
                String personIdStr = patientLinkDal.getPersonId(patientId.toString());
                Map<String, String> hmPatientsForPerson = patientLinkDal.getPatientAndServiceIdsForPerson(personIdStr);
                String serviceIdStr = hmPatientsForPerson.get(patientId.toString());
                if (Strings.isNullOrEmpty(serviceIdStr)) {
                    throw new Exception("Failed to find eds.patient_search record or eds.person_link record for patient " + patientId);
                }
                serviceId = UUID.fromString(serviceIdStr);
            }

            List<UUID> l = hmPatientByService.get(serviceId);
            if (l == null) {
                l = new ArrayList<>();
                hmPatientByService.put(serviceId, l);
            }
            l.add(patientId);
        }

        //do each service
        for (UUID serviceId: hmPatientByService.keySet()) {
            List<UUID> patientIdsForService = hmPatientByService.get(serviceId);
            LOG.debug("Doing " + patientIdsForService.size() + " patients for service " + serviceId);

            queueUpPatientsForSubscriberTransform(serviceId, isBulkDelete, isBulkRefresh, doAdminResources, specificSubscriberConfigNames, patientIdsForService, reason);
        }
    }

}
