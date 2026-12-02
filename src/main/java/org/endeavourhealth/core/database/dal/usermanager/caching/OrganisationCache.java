package org.endeavourhealth.core.database.dal.usermanager.caching;

import org.endeavourhealth.core.database.dal.DalProvider;
import org.endeavourhealth.core.database.dal.datasharingmanager.OrganisationDalI;
import org.endeavourhealth.core.database.dal.datasharingmanager.models.JsonOrganisationCCG;
import org.endeavourhealth.core.database.rdbms.datasharingmanager.models.OrganisationEntity;
import org.endeavourhealth.queuereader.datasteward.DataStewardClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ===========================================================================================
 *  OVERRIDE of the class of the same name in org.endeavourhealth.common:core (1.787-SNAPSHOT).
 * ===========================================================================================
 *
 * <p>(Same override as vhp-messaging-api.) The Queue Reader jar is built without the library copy of this class
 * (src/assembly/jar-with-dependencies.xml), so this copy is used by everything, including the Endeavour pipeline components that call it directly
 * ({@code OpenEnvelope}) or through {@code PublisherHelper.hasDpa} ({@code DetermineRelevantProtocolIds}).</p>
 *
 * <p>The only behavioural change is {@link #doesOrganisationHaveDPA(String)}: instead of reading the old
 * data-sharing-manager tables via {@code DataProcessingAgreementDalI}, it asks the vhp-datasteward API
 * (see {@link DataStewardClient}, which also does the caching). Every other method is the library code
 * unchanged, and the public signatures must stay identical to the library class. {@code OverrideCheck} stops the
 * Queue Reader at startup if this override is not the class that actually got loaded.</p>
 */
public class OrganisationCache {

    /** Marker checked by QueueReaderServices to prove this override is the class that got loaded. */
    private static final String VHP_OVERRIDE = "datasteward";

    private static Map<String, OrganisationEntity> organisationMap = new ConcurrentHashMap<>();
    private static Map<String, String> organisationCCGMap = new ConcurrentHashMap<>();

    private static OrganisationDalI repository = DalProvider.factoryDSMOrganisationDal();

    public static List<OrganisationEntity> getOrganisationDetails(List<String> organisations) throws Exception {
        List<OrganisationEntity> organisationEntities = new ArrayList<>();
        List<String> missingOrgs = new ArrayList<>();

        for (String org : organisations) {
            OrganisationEntity orgInMap = organisationMap.get(org);
            if (orgInMap != null) {
                organisationEntities.add(orgInMap);
            } else {
                missingOrgs.add(org);
            }
        }

        if (missingOrgs.size() > 0) {
            List<OrganisationEntity> entities = repository.getOrganisationsFromList(missingOrgs);

            for (OrganisationEntity org : entities) {
                organisationMap.put(org.getUuid(), org);
                organisationEntities.add(org);
            }
        }

        CacheManager.startScheduler();

        return organisationEntities;

    }

    public static OrganisationEntity getOrganisationDetails(String organisationId) throws Exception {

        OrganisationEntity organisationEntity = organisationMap.get(organisationId);
        if (organisationEntity == null) {
            organisationEntity = repository.getOrganisation(organisationId);
            organisationMap.put(organisationEntity.getUuid(), organisationEntity);
        }

        CacheManager.startScheduler();

        return organisationEntity;

    }

    public static OrganisationEntity getOrganisationDetailsFromOdsCode(String odsCode) throws Exception {

        OrganisationEntity foundOrg = findOrgByOdsInCache(odsCode);
        if (foundOrg == null) {
            foundOrg = repository.getOrganisationsFromOdsCode(odsCode);
            if (foundOrg != null) {
                organisationMap.put(foundOrg.getUuid(), foundOrg);
            }
        }

        CacheManager.startScheduler();

        return foundOrg;

    }

    public static List<OrganisationEntity> getOrganisationDetailsFromOdsCodeList(List<String> odsCodes) throws Exception {

        List<OrganisationEntity> organisationEntities = new ArrayList<>();
        List<String> missingOrgs = new ArrayList<>();

        for (String odsCode : odsCodes) {
            OrganisationEntity foundOrg = findOrgByOdsInCache(odsCode);
            if (foundOrg == null) {
                missingOrgs.add(odsCode);
            } else {
                organisationEntities.add(foundOrg);
            }
        }

        if (missingOrgs.size() > 0) {
            List<OrganisationEntity> entities = repository.getOrganisationsFromOdsList(missingOrgs);

            for (OrganisationEntity org : entities) {
                organisationMap.put(org.getUuid(), org);
                organisationEntities.add(org);
            }
        }
        CacheManager.startScheduler();

        return organisationEntities;

    }

    private static OrganisationEntity findOrgByOdsInCache(String odsCode) throws Exception {

        for (OrganisationEntity org : organisationMap.values()) {
            if (org.getOdsCode().toLowerCase().equals(odsCode.trim().toLowerCase())) {
                return org;
            }
        }

        return null;
    }

    /**
     * CHANGED: the DPA check is answered by the vhp-datasteward API instead of the data-sharing-manager
     * database. Caching is done by {@link DataStewardClient}. As with the original (whose DB call could throw),
     * a failure to reach DataSteward is thrown rather than reported as "no DPA".
     */
    public static boolean doesOrganisationHaveDPA(String odsCode) throws Exception {
        return DataStewardClient.getInstance().hasDpa(odsCode);
    }

    public static List<JsonOrganisationCCG> getCCGForOrganisationList(List<String> odsCodes) throws Exception {
        List<JsonOrganisationCCG> organisationCCGS = new ArrayList<>();
        List<String> missingOrgCCGs = new ArrayList<>();

        for (String ods : odsCodes) {
            String ccgInMap = organisationCCGMap.get(ods);
            if (ccgInMap != null) {
                JsonOrganisationCCG orgCCG = new JsonOrganisationCCG();
                orgCCG.setOdsCode(ods);
                orgCCG.setCcgName(ccgInMap);
                organisationCCGS.add(orgCCG);
            } else {
                missingOrgCCGs.add(ods);
            }
        }

        if (missingOrgCCGs.size() > 0) {
            List<JsonOrganisationCCG> orgCCGList = repository.getCCGForOrganisationOdsList(missingOrgCCGs);

            for (JsonOrganisationCCG orgCCG : orgCCGList) {
                organisationCCGMap.put(orgCCG.getOdsCode(), orgCCG.getCcgName());
                organisationCCGS.add(orgCCG);
            }
        }

        CacheManager.startScheduler();

        return organisationCCGS;

    }

    public static void clearOrganisationCache(String organisationId) throws Exception {
        organisationMap.remove(organisationId);

        DataStewardClient client = currentDataStewardClient();
        if (client != null) {
            client.evict(organisationId);
        }
    }

    public static void flushCache() throws Exception {
        organisationMap.clear();
        organisationCCGMap.clear();

        DataStewardClient client = currentDataStewardClient();
        if (client != null) {
            client.clearCache();
        }
    }

    private static DataStewardClient currentDataStewardClient() {
        try {
            return DataStewardClient.getInstance();
        } catch (IllegalStateException notInitialised) {
            return null;
        }
    }
}
