package de.samply.directory_sync_service.directory.graphql;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import de.samply.directory_sync_service.Util;
import de.samply.directory_sync_service.converter.ConvertDirectoryCollectionGetToCollections;
import de.samply.directory_sync_service.directory.DirectoryApi;
import de.samply.directory_sync_service.directory.model.Biobank;
import de.samply.directory_sync_service.model.Collections;
import de.samply.directory_sync_service.directory.model.DirectoryCollectionPut;
import de.samply.directory_sync_service.model.BbmriEricId;
import de.samply.directory_sync_service.converter.ConvertCollectionsToDirectoryCollectionPut;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.text.Normalizer;
import java.util.Optional;

/**
 * The DirectoryApiGraphql class provides an interface for interacting with the Directory service.
 * This class allows for fetching and updating biobank and collection information, managing star models,
 * and performing various validation and correction operations.
 * It supports a mock mode for testing purposes, where no real Directory interactions are performed.
 */
public class DirectoryApiGraphql extends DirectoryApi {
  private final String username;
  private final String password;
  private String token;
  private final DirectoryCallsGraphql directoryCallsGraphql;
  private final DirectoryEndpointsGraphql directoryEndpointsGraphql;
  private final Map<String,String> databaseEricEndpointMap = new HashMap<>();
  private final Map<String,Boolean> columnInTableMap = new HashMap<>();

  private String defaultContact = null;
  private boolean useTransactions;
  private final Map<String, List<String>> pendingMutations = new HashMap<>();


  /**
   * Constructs a new instance.
   * If we are not in mocking mode, log in to the Directory.
   *
   * @param baseUrl The base URL of the Directory service.
   * @param mockDirectory If true, the instance operates in mock mode, returning fake data.
   * @param username The username for authenticating with the Directory.
   * @param password The password for authenticating with the Directory.
   */
  public DirectoryApiGraphql(String baseUrl, boolean mockDirectory, String username, String password, String token) {
    super(mockDirectory);
    logger.info("DirectoryApiGraphql: baseUrl: " + baseUrl);
    this.directoryCallsGraphql = new DirectoryCallsGraphql(baseUrl, username, password);
    this.directoryEndpointsGraphql = new DirectoryEndpointsGraphql();
    directoryEndpoints = new DirectoryEndpointsGraphql();
    this.username = username;
    this.password = password;
    this.token = token;

    logger.debug("DirectoryApiGraphql: constructed");
  }

  public void setDefaultContact(String defaultContact) {
    this.defaultContact = defaultContact;
  }

  /**
   * Log in to the Directory. You can log in as many times as you like.
   */
  public boolean login() {
    if (mockDirectory)
      // Don't try logging in if we are mocking
      return true;

    try {
      if (token == null || token.isEmpty()) {
        // Use username/password combination to log in, if no token is available.
        String graphqlCommand = "mutation {\n" +
                "  signin(password: \"" + password + "\", email: \"" + username + "\") {\n" +
                "    message\n" +
                "    token\n" +
                "  }\n" +
                "}";

        String endpoint = directoryEndpointsGraphql.getLoginEndpoint();
        JsonObject result = directoryCallsGraphql.runGraphqlCommand(endpoint, graphqlCommand);
        if (result == null) {
          logger.warn("login: result is null");
          return false;
        }

        JsonElement signin = result.get("signin");
        if (signin == null) {
          logger.warn("login: signin is null");
          logger.warn("login: result: " + Util.jsonStringFomObject(result));
          return false;
        }

        JsonElement tokenObject = signin.getAsJsonObject().get("token");
        if (tokenObject == null) {
          logger.warn("login: tokenObject is null");
          logger.warn("login: signin: " + Util.jsonStringFomObject(signin));
          return false;
        }

        token = tokenObject.getAsString();
      }

      if (token == null) {
        logger.warn("login: token is null");
        return false;
      }

      if (token.isEmpty()) {
        logger.warn("login: token is empty");
        return false;
      }

      directoryCallsGraphql.setToken(token);
    } catch (Exception e) {
      logger.warn("login: exception: " + Util.traceFromException(e));
      return false;
    }

    logger.debug("DirectoryApiGraphql.login: log in successful");

    return true;
  }

  /**
   * Enables deferred data writes. Disabling transactions discards any unsubmitted writes.
   */
  @Override
  public void setUseTransactions(boolean useTransactions) {
    this.useTransactions = useTransactions;
    if (!useTransactions)
      pendingMutations.clear();
    else
      logger.info("setUseTransactions: using transactions");
  }

  /**
   * Executes a mutation field either immediately or, if transactions are enabled, queues it
   * with a unique alias for the next call to {@link #runTransaction()}.
   *
   * @param endpoint the database GraphQL endpoint
   * @param field a single mutation field including its arguments and selection set,
   *              without the enclosing mutation operation
   * @return the response data or {@code null} on failure for immediate execution.
   *         An empty JSON object indicates that the field was queued and has yet to execute.
   */
  private JsonObject submitMutation(String endpoint, String field) {
    if (!useTransactions)
      return directoryCallsGraphql.runGraphqlCommand(endpoint, "mutation {\n  " + field + "\n}");

    List<String> fields = pendingMutations.computeIfAbsent(endpoint, key -> new ArrayList<>());
    // GraphQL requires distinct response names for repeated inserts, updates or deletes.
    fields.add("op" + fields.size() + ": " + field);
    return new JsonObject(); // Accepted for submission. A null result triggers immediate retries.
  }

  /**
   * Submits the queued writes once, in order. Transaction mode stays enabled.
   */
  @Override
  public void runTransaction() {
    if (!useTransactions || pendingMutations.isEmpty())
      return;

    try {
      if (pendingMutations.size() != 1 || pendingMutations.containsKey(null))
        logger.error("A transaction requires a single resolved database endpoint");

      var batch = pendingMutations.entrySet().iterator().next();
      String command = "mutation {\n  " + String.join("\n  ", batch.getValue()) + "\n}";
      if (directoryCallsGraphql.runGraphqlCommand(batch.getKey(), command) == null)
        logger.error("GraphQL transaction failed for " + batch.getKey());
    } finally {
      pendingMutations.clear();
    }
  }

  /**
   * Fetches the Biobank with the given {@code id}.
   *
   * @param id the ID of the Biobank to fetch.
   * @return either the Biobank or null if an error occurs
   */
  public Biobank fetchBiobank(BbmriEricId id) {
    Biobank biobank = new Biobank();

    if (mockDirectory)
      // Return a fake Biobank if we are mocking
      return biobank;

    try {
      String countryCode = id.getCountryCode();
      logger.info("fetchBiobank: fetching biobank: " + id);
      Map<String, Object> item = directoryCallsGraphql.runGraphqlQueryReturnMap(getDatabaseEricEndpoint(countryCode), "Biobanks", "filter: { id: { equals: \"" + id + "\" } }", new ArrayList<>(List.of("id", "name")));
      if (item == null) {
        logger.warn("fetchBiobank: item is null");
        return null;
      }
      if (item.isEmpty()) {
        logger.warn("fetchBiobank: no results from query");
        return biobank;
      }

      String biobankId = (String) item.get("id");

      if (!id.toString().equals(biobankId)) {
        logger.warn("fetchBiobank: id in item: " + biobankId + " does not match id: " + id);
        return null;
      }

      biobank.setAcronym((String) item.get("acronym"));
      biobank.setCapabilities((List<Map>) item.get("capabilities"));
      biobank.setContact((Map) item.get("contact"));
      biobank.setCountry((Map) item.get("country"));
      biobank.setDescription((String) item.get("description"));
      biobank.setHead((Map) item.get("head"));
      biobank.setId(biobankId);
      biobank.setJuridicalPerson((String) item.get("juridical_person"));
      biobank.setLatitude((String) item.get("latitude"));
      biobank.setLocation((String) item.get("location"));
      biobank.setLongitude((String) item.get("longitude"));
      biobank.setName((String) item.get("name"));
      biobank.setNetwork((List<Map>) item.get("network"));
      biobank.setUrl((String) item.get("url"));
    } catch (Exception e) {
      logger.warn("fetchBiobank: Exception during biobank import: " + Util.traceFromException(e));
      return null;
    }

    return biobank;
  }

  /**
   * Make API calls to the Directory to fill a Collections object with attributes
   * for all of the collections listed in collectionIds. The countryCode is not used.
   *
   * @param collections
   */
  public void fetchBasicCollectionData(Collections collections) {
    if (mockDirectory) {
      // Dummy return if we're in mock mode
      return;
    }

    logger.info("fetchBasicCollectionData: entered");

    login();

    for (String collectionId: collections.getCollectionIds()) {
      logger.info("fetchBasicCollectionData: collectionId: " + collectionId);
      String graphqlCommand = "query {" +
              "  Collections( filter: { id: { equals: \"" + collectionId + "\" } } ) {\n" +
              "    id\n" +
              "    name\n" +
              "    description\n" +
              "    country {\n" +
              "      label\n" +
              "      name\n" +
              "    }\n" +
              "    contact {" +
              "      id\n" +
              "      email\n" +
              "    }\n" +
              "    biobank {\n" +
              "      id\n" +
              "      name\n" +
              "    }\n" +
              "    type {\n" +
              "      name\n" +
              "      label\n" +
              "    }\n" +
              "    data_categories {\n" +
              "      name\n" +
              "      label\n" +
              "    }\n" +
              "    order_of_magnitude {\n" +
              "      name\n" +
              "      label\n" +
              "    }\n" +
              "  }\n" +
              "}";

      String collectionCountryCode = extractCountryCodeFromBbmriEricId(collectionId);
      logger.info("fetchBasicCollectionData: collectionCountryCode: " + collectionCountryCode);
      List<Map<String, Object>> collectionsList = directoryCallsGraphql.runGraphqlQueryReturnList(getDatabaseEricEndpoint(collectionCountryCode), graphqlCommand);
      if (collectionsList == null) {
        logger.warn("fetchBasicCollectionData: collectionsList list is null");
        continue;
      }
      if (collectionsList.size() == 0) {
        logger.warn("fetchBasicCollectionData: collectionsList list is empty");
        continue;
      }

      Map<String, Object> collectionMap = collectionsList.get(0);

      if (collectionMap == null) {
        logger.warn("fetchBasicCollectionData: entity get item is null, does the collection exist in the Directory: " + collectionId);
        continue;
      }
      ConvertDirectoryCollectionGetToCollections.addCollectionFromMap(collections, collectionId, collectionMap);
    }
  }

  public void showCollectionsKnownToDirectory(Collections collections) {
    if (mockDirectory) {
      // Dummy return if we're in mock mode
      return;
    }

    login();

    for (String collectionId: collections.getCollectionIds()) {
      String graphqlCommand = "query {" +
              "  Collections( filter: { id: { equals: \"" + collectionId + "\" } } ) {\n" +
              "    id\n" +
              "    name\n" +
              "    description\n" +
              "    country {\n" +
              "      label\n" +
              "      name\n" +
              "    }\n" +
              "    contact {" +
              "      id\n" +
              "      email\n" +
              "    }\n" +
              "    biobank {\n" +
              "      id\n" +
              "      name\n" +
              "    }\n" +
              "    type {\n" +
              "      name\n" +
              "      label\n" +
              "    }\n" +
              "    data_categories {\n" +
              "      name\n" +
              "      label\n" +
              "    }\n" +
              "    order_of_magnitude {\n" +
              "      name\n" +
              "      label\n" +
              "    }\n" +
              "  }\n" +
              "}";

      String collectionCountryCode = extractCountryCodeFromBbmriEricId(collectionId);
      List<Map<String, Object>> collectionsList = directoryCallsGraphql.runGraphqlQueryReturnList(getDatabaseEricEndpoint(collectionCountryCode), graphqlCommand);
      if (collectionsList == null) {
        logger.warn("showCollectionsKnownToDirectory: collectionId: " + collectionId + ", collectionsList list is null");
        continue;
      }
      if (collectionsList.size() == 0) {
        logger.warn("showCollectionsKnownToDirectory: collectionId: " + collectionId + ", collectionsList list is empty");
        continue;
      }

      Map<String, Object> collectionMap = collectionsList.get(0);

      if (collectionMap == null)
        logger.info("showCollectionsKnownToDirectory: collectionId: " + collectionId + ", entity get item is null");
      else
        logger.info("showCollectionsKnownToDirectory: collectionId: " + collectionId + ", retrieved collection:\n" + Util.jsonStringFomObject(collectionMap));
    }
  }

  /**
   * Send aggregated collection information to the Directory.
   *
   * @param collections Summary information about one or more collections
   * @return an outcome, either successful or null
   */
  public boolean sendUpdatedCollections(Collections collections) {
    if (mockDirectory) {
      // Dummy return if we're in mock mode
      return true;
    }

    // Convert Collections object into a DirectoryCollectionPut object. This is
    // really intended for use with the RESTful API, but it can be mutated to
    // work with the GraphQL interface as well.
    DirectoryCollectionPut directoryCollectionPut = ConvertCollectionsToDirectoryCollectionPut.convert(collections);
    if (directoryCollectionPut == null) {
      logger.warn("sendUpdatedCollections: Problem converting FHIR attributes to Directory attributes");
      return false;
    }
    logger.info("sendUpdatedCollections: 1 directoryCollectionPut.getCollectionIds().size()): " + directoryCollectionPut.getCollectionIds().size());

    login();

    // Try to find a valid contact person in the available collections
    String contact = defaultContact;
    for (String collectionId: directoryCollectionPut.getCollectionIds()) {
      Map<String, Object> entity = directoryCollectionPut.getEntity(collectionId);
      if (entity.containsKey("contact")) {
        contact = entity.get("contact").toString();
        break;
      }
    }
    logger.info("sendUpdatedCollections: contact: " + contact);

    for (String collectionId: directoryCollectionPut.getCollectionIds()) {
      try {
        logger.info("sendUpdatedCollections: about to update collection: " + collectionId);

        Map<String, Object> entity = directoryCollectionPut.getEntity(collectionId);
        cleanEntity(entity);
        if (entity.containsKey("timestamp")) {
          String timestamp = cleanTimestamp(entity.get("timestamp").toString());
          logger.info("sendUpdatedCollections: using timestamp: " + timestamp);
          entity.put("timestamp", timestamp);
        } else
          logger.warn("sendUpdatedCollections: no timestamp available for this entity");
        insertMissingAttributesIntoEntity(directoryCollectionPut, entity);
        if (entity.containsKey("id")) {
          // The Directory likes to see country, name and description when creating or updating a collection,
          // so invent them if not already there.
          if (!entity.containsKey("name"))
            entity.put("name", entity.get("id"));
          if (!entity.containsKey("description"))
            entity.put("description", entity.get("name"));
          if (!entity.containsKey("country")) {
            Optional<BbmriEricId> idOption = BbmriEricId.valueOf((String) entity.get("id"));
            if (idOption.isPresent())
              entity.put("country", idOption.get().getCountryCode());
          }
        }
        // The Directory also wants to have a contact when it creates or updates a collection, so
        // if we don't already have one, use the default.
        if (!entity.containsKey("contact") && contact != null)
            entity.put("contact", contact);
        transformEntityForEmx2(entity);
        deleteUnknownFieldsFromEntity(extractCountryCodeFromBbmriEricId(collectionId), entity);

        JsonObject result = sendUpdatedCollection(collectionId, entity);

        // If something went wrong when trying to send the GraphQL, successively replace
        // attributes with other values and try resending. This may fix the problem, or at
        // least help to identify where the error is coming from.
        if (result == null) {
          logger.warn("sendUpdatedCollections: result is null for collectionId: " + collectionId + ", Running sendUpdatedNewlineAndQuotesTextCollection.");
          // Remove newlines from name and description.
          result = sendUpdatedNewlineAndQuotesTextCollection(collectionId, entity);
        }
        if (result == null) {
          logger.warn("sendUpdatedCollections: result is null for collectionId: " + collectionId + ", Running sendUpdatedSpecialCharacterTextCollection.");
          // Remove special characters from name and description.
          result = sendUpdatedSpecialCharacterTextCollection(collectionId, entity);
        }
        if (result == null) {
          logger.warn("sendUpdatedCollections: result is null for collectionId: " + collectionId + ", Running sendUpdatedCollectionDeleteIndividualListAttributes.");
          // Try deleting individual list attributes.
          result = sendUpdatedCollectionDeleteIndividualListAttributes(collectionId, entity);
        }
        if (result == null) {
          logger.warn("sendUpdatedCollections: result is null for collectionId: " + collectionId + ", Running sendUpdatedCollectionDeleteAllListAttributes.");
          // Try deleting ALL list attributes.
          result = sendUpdatedCollectionDeleteAllListAttributes(collectionId, entity);
        }
        if (result == null)
          logger.warn("sendUpdatedCollections: result is null for collectionId: " + collectionId + ", no further fallbacks available, so giving up.");
        else
          logger.info("sendUpdatedCollections: result is OK for collectionId: " + collectionId);
      } catch (Exception e) {
        logger.warn("sendUpdatedCollections: problem for collectionId: " + collectionId + ", exception: " + Util.traceFromException(e));
      }
    }

    return true;
  }

  private JsonObject sendUpdatedCollection(String collectionId, Map<String, Object> entity) {
    String entityGraphql = mapToGraphQL(entity);
    String countryCode = extractCountryCodeFromBbmriEricId(collectionId);

    // If the collection is already in the Directory, update it, otherwise insert a fresh copy.
    String operation = collectionIdKnownToDirectory(collectionId) ? "update" : "insert";
    String field = operation + " (Collections: \n" + entityGraphql + "  ) { message }";
    logger.info("sendUpdatedCollection: collectionId: " + collectionId);
    JsonObject result = submitMutation(getDatabaseEricEndpoint(countryCode), field);

    // Note: the minimal requirement for a successful collection push is that the following
    // attributes are present: country, description, contact, name, id, biobank.
    // In order to work on a local MOLGENIS, the following additional attributes are necessary:
    // biobank_label, national_node.

//    String cyprusGraphQlCommand = "mutation { update (Collections: {\n" +
//            "    diagnosis_available:[{name:\"urn:miriam:icd:C20\"},{name:\"urn:miriam:icd:C18.7\"}],\n" + // diagnosis field absent in Cyprus
//            "    country:{name:\"EU\"},\n" +
//            "    data_categories:[{name:\"ANTIBODIES\"}],\n" +
//            "    sex:[{name:\"FEMALE\"},{name:\"MALE\"}],\n" +
//            "    description:\"bbmri-eric:ID:EU_BBMRI-ERIC:collection:CRC-Cohort\",\n" +
//            "    biobank_label:\"bbmri-eric:ID:EU_BBMRI-ERIC\",\n" +
//            "    type:[{name:\"POPULATION_BASED\"}],\n" +
//            "    age_low:85,\n" +
//            "    national_node:{id:\"EU\"},\n" +
//            "    size:14,\n" +
//            "    order_of_magnitude_donors:{name:\"0\"},\n" +
//            "    materials:[{name:\"OTHER\"},{name:\"TISSUE_PARAFFIN_EMBEDDED\"},{name:\"TISSUE_FROZEN\"}],\n" +
//            "    contact:{id:\"erdi\"},\n" +
//            "    name:\"bbmri-eric:ID:EU_BBMRI-ERIC:collection:CRC-Cohort\",\n" +
//            "    age_high:86,\n" +
//            "    id:\"bbmri-eric:ID:EU_BBMRI-ERIC:collection:CRC-Cohort\",\n" +
//            "    number_of_donors:2,\n" +
//            "    order_of_magnitude:{name:\"1\"},\n" +
//            "    biobank:{id:\"bbmri-eric:ID:EU_BBMRI-ERIC\"},\n" +
//            "    timestamp:\"2026-06-19T11:30:28\"\n" +
//            "}  ) { message } }\n";
//    JsonObject cyprusResult = directoryCallsGraphql.runGraphqlCommand(getDatabaseEricEndpoint(countryCode), cyprusGraphQlCommand);
//    if (cyprusResult == null)
//      logger.info("sendUpdatedCollection: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA cyprusResult is null.");
//    else
//      logger.info("sendUpdatedCollection: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA cyprusResult is OK.");

    return result;
  }

  /**
   * Ask the Directory if it knows about the supplied collection ID.
   *
   * @param collectionId
   * @return
   */
  private boolean collectionIdKnownToDirectory(String collectionId) {
    String countryCode = extractCountryCodeFromBbmriEricId(collectionId);
    List<String> directoryknownCollectionIds = fetchKnownCollectionIds(countryCode);
    if (directoryknownCollectionIds == null) {
      logger.info("collectionIdKnownToDirectory: not able to get known collection ids from Directory");
      return false;
    }

    return directoryknownCollectionIds.contains(collectionId);
  }

  /**
   * Try replacing newlines and quotes in the name and description attributes and then sending the corresponding GraphQL
   * to the Directory, to see if it fixes the 400 error.
   *
   * Return value is null if no change was necessary or if the change was not successful.
   *
   * @param collectionId
   * @param entity
   * @return
   */
  private JsonObject sendUpdatedNewlineAndQuotesTextCollection(String collectionId, Map<String, Object> entity) {
    boolean textChanged = false;

    try {
      if (entity.containsKey("name")) {
        String name = (String) entity.get("name");
        String cleanedName = replaceNewlines(replaceQuotes(name));
        if (!name.equals(cleanedName)) {
          entity.put("name", cleanedName);
          logger.info("sendUpdatedNewlineAndQuotesTextCollection: corrected name: " + cleanedName);
          textChanged = true;
        }
      } else
        logger.warn("sendUpdatedNewlineAndQuotesTextCollection: no name attribute in entity.");
    } catch (Exception e) {
      logger.warn("sendUpdatedNewlineAndQuotesTextCollection: problem correcting name for collectionId: " + collectionId + ", exception: " + Util.traceFromException(e));
    }

    try {
      if (entity.containsKey("description")) {
        String description = (String) entity.get("description");
        String cleanedDescription = replaceNewlines(replaceQuotes(description));
        if (!description.equals(cleanedDescription)) {
          entity.put("description", cleanedDescription);
          logger.info("sendUpdatedNewlineAndQuotesTextCollection: corrected description: " + cleanedDescription);
          textChanged = true;
        }
      } else
        logger.warn("sendUpdatedNewlineAndQuotesTextCollection: no description attribute in entity.");
    } catch (Exception e) {
      logger.warn("sendUpdatedNewlineAndQuotesTextCollection: problem correcting description for collectionId: " + collectionId + ", exception: " + Util.traceFromException(e));
    }

    JsonObject result = null;
    if (textChanged)
      result = sendUpdatedCollection(collectionId, entity);
    else
      logger.info("sendUpdatedNewlineAndQuotesTextCollection: no change necessary, returning null.");

    return result;
  }

  /**
   * Try replacing special characters in the name and description attributes and then sending the corresponding GraphQL
   * to the Directory, to see if it fixes the 400 error.
   *
   * Return value is null if no change was necessary or if the change was not successful.
   *
   * @param collectionId
   * @param entity
   * @return
   */
  private JsonObject sendUpdatedSpecialCharacterTextCollection(String collectionId, Map<String, Object> entity) {
    boolean textChanged = false;

    try {
      if (entity.containsKey("name")) {
        String name = (String) entity.get("name");
        String cleanedName = replaceSpecialCharacters(name);
        if (!name.equals(cleanedName)) {
          entity.put("name", cleanedName);
          logger.info("sendUpdatedSpecialCharacterTextCollection: corrected name: " + cleanedName);
          textChanged = true;
        }
      } else
        logger.warn("sendUpdatedSpecialCharacterTextCollection: no name attribute in entity.");
    } catch (Exception e) {
      logger.warn("sendUpdatedSpecialCharacterTextCollection: problem correcting name for collectionId: " + collectionId + ", exception: " + Util.traceFromException(e));
    }

    try {
      if (entity.containsKey("description")) {
        String description = (String) entity.get("description");
        String cleanedDescription = replaceSpecialCharacters(description);
        if (!description.equals(cleanedDescription)) {
          entity.put("description", cleanedDescription);
          logger.info("sendUpdatedSpecialCharacterTextCollection: corrected description: " + cleanedDescription);
          textChanged = true;
        }
      } else
        logger.warn("sendUpdatedSpecialCharacterTextCollection: no description attribute in entity.");
    } catch (Exception e) {
      logger.warn("sendUpdatedSpecialCharacterTextCollection: problem correcting description for collectionId: " + collectionId + ", exception: " + Util.traceFromException(e));
    }

    JsonObject result = null;
    if (textChanged)
      result = sendUpdatedCollection(collectionId, entity);
    else
      logger.info("sendUpdatedSpecialCharacterTextCollection: no change necessary, returning null.");

    return result;
  }

  private String replaceNewlines(String text) {
    if (text == null || text.isEmpty())
      return text;
    // Replace newlines with spaces.
    String cleaned = text
            .replaceAll("\\R", " ");

    return cleaned;
  }

  private String replaceQuotes(String text) {
    if (text == null || text.isEmpty())
      return text;
    // Replace double quotes.
    String cleaned = text
            .replaceAll("\"", "");

    return cleaned;
  }

  private String replaceSpecialCharacters(String text) {
    if (text == null || text.isEmpty())
      return text;

    // Replace special characters with the nearest applicable standard ASCII.
    String cleaned = Normalizer.normalize(text, Normalizer.Form.NFD)
            .replaceAll("\\p{M}", "")
            .replaceAll("[^\\p{ASCII}]", "");

    // Check the cleaned text. If it has no regular characters left, discard it.
    if (!cleaned.chars().anyMatch(ch -> Character.isLetterOrDigit(ch))) {
      logger.warn("replaceSpecialCharacters: it looks like all regular characters have been deleted, so rejecting changes. text: " + text + ", cleaned: " + cleaned);
      return text;
    }

    return cleaned;
  }

  private static final List<String> LIST_ATTRIBUTES = List.of("diagnosis_available", "sex", "storage_temperatures", "materials");
  /**
   * Try deleting each of the list attributes in an entity and then sending the corresponding GraphQL
   * to the Directory, to see if it fixes the 400 error.
   *
   * @param collectionId
   * @param entity
   * @return
   */
  private JsonObject sendUpdatedCollectionDeleteIndividualListAttributes(String collectionId, Map<String, Object> entity) {
    JsonObject result = null;
    for (String attribute: LIST_ATTRIBUTES) {
      Map<String, Object> clonedEntity = cloneEntity(entity);
      clonedEntity.remove(attribute);
      result = sendUpdatedCollection(collectionId, clonedEntity);
      if (result != null) {
        logger.info("sendUpdatedEmptyListAttributeCollection: inserting empty attribute " + attribute + " was successful!!!");
        break;
      }
    }

    return result;
  }

  /**
   * Try deleting all of the list attributes in an entity and then sending the corresponding GraphQL
   * to the Directory, to see if it fixes the 400 error.
   *
   * @param collectionId
   * @param entity
   * @return
   */
  private JsonObject sendUpdatedCollectionDeleteAllListAttributes(String collectionId, Map<String, Object> entity) {
    JsonObject result = null;
    Map<String, Object> clonedEntity = cloneEntity(entity);
    for (String attribute: LIST_ATTRIBUTES)
      clonedEntity.remove(attribute);
    result = sendUpdatedCollection(collectionId, clonedEntity);

    return result;
  }

  /**
   * Shallow clone the entity.
   *
   * @param entity
   * @return
   */
  private Map<String, Object> cloneEntity(Map<String, Object> entity) {
    HashMap<String, Object> clonedEntity = new HashMap<>();
    for (String attribute: entity.keySet())
      clonedEntity.put(attribute, entity.get(attribute));

    return clonedEntity;
  }

  /**
   * Deletes unknown fields from an entity.
   * <p>
   * Background: different implementations of the Directory support different fields
   * in the Collection type. In particular, the "national_node" and "biobank_label"
   * fields are not universally supported. This method will make an API call to the
   * Directory to see if these fields are known, and if not, will delete them from
   * the entity.
   *
   * @param countryCode The country code used to determine the database endpoint.
   * @param entity The entity map from which to delete unknown fields.
   */
  private void deleteUnknownFieldsFromEntity(String countryCode, Map<String, Object> entity) {
    if (entity.containsKey("national_node") && !isColumnInTable(countryCode, "Collections", "national_node"))
      entity.remove("national_node");
    if (entity.containsKey("biobank_label") && !isColumnInTable(countryCode, "Collections", "biobank_label"))
      entity.remove("biobank_label");
  }

  /**
   * Converts a Java {@link Map} to a GraphQL mutation-friendly string format.
   * <p>
   * This method transforms a provided Map into a format compatible with GraphQL
   * mutations by first serializing it to JSON and then modifying the JSON output
   * to match GraphQL syntax (e.g., removing quotes around keys).
   * </p>
   * Nested maps and arrays can be handled by this method.
   * </p>
   * @param map The {@link Map} to be converted to a GraphQL mutation-friendly string.
   * @return A {@code String} representing the GraphQL-compatible format of the input map.
  */
  private String mapToGraphQL(Map<String, Object> map) {
    // Convert Map to JSON using Gson
    Gson gson = new GsonBuilder().serializeNulls().create();  // Handles nulls if needed
    String json = gson.toJson(map);

    // Post-process JSON for GraphQL syntax
    return json.replaceAll("\"([^\"]+)\":", "$1:");
  }

  /**
   * Updates the fact tables block for a specific country with the provided data.
   *
   * @param countryCode The country code, e.g. DE.
   * @param factTablesBlock A list of maps representing the fact tables block data.
   * @return true if the update was successful, false otherwise.
   */
  @Override
  protected boolean updateFactTablesBlock(String countryCode, List<Map<String, String>> factTablesBlock) {
    if (factTablesBlock.size() == 0)
      // Nothing to insert
      return true;

    // The national_node attribute is needed by some Directory versions, but not by others.
    // To find out what the current Directory requires, we need to do a little bit of introspection
    // in the Directory's GrapgQL API.
    boolean includeNationalNode = isColumnInTable(countryCode, "CollectionFacts", "national_node");

    String databaseEricEndpoint = getDatabaseEricEndpoint(countryCode);
    logger.info("updateFactTablesBlock: databaseEricEndpoint: " + databaseEricEndpoint);

    int factCounter = 0;
    for (Map<String, String> factTable : factTablesBlock)
      try {
        if (!factTable.containsKey("national_node") && countryCode != null && !countryCode.isEmpty())
          factTable.put("national_node", countryCode);

        String factTableAttributeString = buildFactTableAttributeString(factTable, includeNationalNode);
        String field = "insert( CollectionFacts: { " + factTableAttributeString + " } ) { message }";
        JsonObject result = submitMutation(databaseEricEndpoint, field);
        if (result == null) {
          logger.warn("updateFactTablesBlock: result is null with national_node attribute");
          return false;
        }
        factCounter++;
      } catch (Exception e) {
        logger.warn("updateFactTablesBlock: Exception during fact updating: " + Util.traceFromException(e));
        return false;
      }

    if (useTransactions)
      return true;

    logger.info("updateFactTablesBlock: uploaded " + factCounter + " facts");
    examineFactTable(databaseEricEndpoint);

    return true;
  }

  /**
   * Take a look at the fact table in the GraphQL database and print what is found.
   * @param databaseEndpoint
   */
  private void examineFactTable(String databaseEndpoint) {
    try {
      String graphqlCommand = "query {" +
              "  CollectionFacts {\n" +
              "    id\n" +
              "  }\n" +
              "}";

      JsonObject data = directoryCallsGraphql.runGraphqlCommand(databaseEndpoint, graphqlCommand);
      if (data == null)
        logger.info("examineFactTable: data is null, problem executing graphqlCommand: " + graphqlCommand);
      else {
        logger.info("examineFactTable: data is not null, suggesting that a fact table is present in the Directory instance that you are uploading to");
        List<String> collectionFactIds = extractIdsFromJsonObjectForField(data, "CollectionFacts");

        if (collectionFactIds == null)
          logger.info("examineFactTable: collectionFactIds == null, suggesting that the facts in the Directory instance do not have IDs.");
        else if (collectionFactIds.size() == 0)
          logger.info("examineFactTable: collectionFactIds is empty. Either no facts were generated or the facts did not get successfully uploaded.");
        else
          logger.info("examineFactTable: collectionFactIds count: " + collectionFactIds.size() + ", this looks good!");
      }
    } catch (Exception e) {
      logger.warn("examineFactTable: error getting data from Molgenis via GraphQL");
      logger.warn("examineFactTable: exception: " + Util.traceFromException(e));
    }
  }

  /**
   * Checks if a specific column exists in a Directory GraphQL table for a given country code.
   * The Directory GraphQL API may need to be called to complete this task.
   *
   * @param countryCode The country code used to determine the database endpoint. E.g. "DE".
   * @param tableName The name of the table to check for the column. E.g. "CollectionFacts".
   * @param columnName The name of the column to check for existence. E.g. "national_node".
   * @return true if the column exists in the specified table, false otherwise. Also returns
   *         false on error.
   */
  private boolean isColumnInTable(String countryCode, String tableName, String columnName) {
    // Prevent the same column from being checked multiple times
    String hash = countryCode + tableName + columnName;
    if (columnInTableMap.containsKey(hash))
      return columnInTableMap.get(hash);

    String graphqlCommand = "{\n" +
            "  _schema {\n" +
            "    settings {\n" +
            "      key\n" +
            "      value\n" +
            "    }\n" +
            "    tables {\n" +
            "      name\n" +
            "      columns {\n" +
            "        name\n" +
            "      }\n" +
            "    }\n" +
            "  }\n" +
            "}";

    boolean found = false;
    try {
      JsonObject result = directoryCallsGraphql.runGraphqlCommand(getDatabaseEricEndpoint(countryCode), graphqlCommand);
      if (result == null) {
        logger.warn("isColumnInTable: result is null");
        return false;
      }
      JsonArray tableArray = result.get("_schema").getAsJsonObject().get("tables").getAsJsonArray();

      for (JsonElement jsonElement : tableArray) {
        JsonObject table = jsonElement.getAsJsonObject();
        String tableNameFound = table.get("name").getAsString();
        if (tableNameFound.equals(tableName)) {
          JsonArray columns = table.get("columns").getAsJsonArray();

          // Is columnName in the list of columns?
          for (JsonElement column : columns) {
            String foundColumnName = column.getAsJsonObject().get("name").getAsString();
            if (foundColumnName.equals(columnName)) {
              found = true;
              break;
            }
          }
          break;
        }
      }
    } catch (Exception e) {
      logger.warn("isColumnInTable: exception: " + Util.traceFromException(e));
    }

    columnInTableMap.put(hash, found);
    return found;
  }

  /**
   * Builds a String representation of the attributes for updating a Directory fact table using GraphQL,
   * based on the provided map of key-value pairs.
   *
   * @param factTable The map containing key-value pairs representing the attributes for the fact table.
   * @param includeNationalNode Flag to indicate whether to include the national node attribute.
   * @return A string representation of the fact table attributes for updating.
   */
  private String buildFactTableAttributeString(Map<String, String> factTable, boolean includeNationalNode) {
    StringBuilder result = new StringBuilder();
    boolean first = true;

    for (Map.Entry<String, String> entry : factTable.entrySet()) {
      String key = entry.getKey();
      if (key.equals("national_node") && !includeNationalNode)
        continue; // including national_node causes problems with directory-playground.molgenis.net
      if (!first) {
        result.append(", ");  // Add comma between key-value pairs
      } else {
        first = false;
      }

      String value = entry.getValue();

      String transformedValue = "\"" + value + "\""; // Default: surround value with double quotes
      // Transform value depending on its type
      if (
              key.equals("age_range") ||
              key.equals("sex") ||
              key.equals("disease") ||
              key.equals("sample_type"))
        transformedValue = wrapValueInHashWithAttribute("name", value);
      else if (
              key.equals("national_node") ||
              key.equals("collection")
      )
        transformedValue = wrapValueInHashWithAttribute("id", value);
      else if (
              key.equals("number_of_samples") ||
              key.equals("number_of_donors")
      )
        transformedValue = value; // Don't put quotes around numbers

      // Append the key and value in the desired format
      result.append(key).append(": ").append(transformedValue);
    }

    return result.toString();
  }

  /**
   * Wraps a given name/value pair in a format suitable for GraphQL.
   *
   * @param attributeName The name of the attribute.
   * @param value The value to be wrapped.
   * @return Formatted name/value pair as a String.
   */
  private String wrapValueInHashWithAttribute(String attributeName, String value) {
    return "{ " + attributeName + ": \"" + value + "\" }";
  }

  private boolean getFactPageToggle = false; // used to ensure that getNextPageOfFactIdsForCollection gets run only once
  /**
   * Retrieves a list of fact IDs from the Directory associated with a specific collection.
   *
   * @param collectionId The ID of the collection to retrieve fact IDs for.
   * @return A list of fact IDs for the specified collection, or null if there is an issue retrieving the data. An empty list indicates that there are no more facts left to be retrieved.
   */
  @Override
  protected List<String> getNextPageOfFactIdsForCollection(String collectionId) {
    String countryCode = extractCountryCodeFromBbmriEricId(collectionId);
    List<String> factIds = new ArrayList<>();

    // Use getFactPageToggle to ensure that this method gets run only once.
    // My assumption is that the GraphQL API does not do any paging, so that a single API
    // call gets everything.
    if (getFactPageToggle) {
        getFactPageToggle = false;
        return factIds;
    }
    getFactPageToggle = true;

    try {
      ArrayList<String> attributeNames = new ArrayList<>(List.of("id collection { id }"));
      logger.info("getNextPageOfFactIdsForCollection: collectionId: " + collectionId);
      List<Map<String, Object>> collectionFactsList = directoryCallsGraphql.runGraphqlQueryReturnList(getDatabaseEricEndpoint(countryCode), "CollectionFacts", null, attributeNames);
      if (collectionFactsList == null) {
        logger.warn("getNextPageOfFactIdsForCollection: collectionFactsList is null for collectionId: " + collectionId + ", there may be a problem");
        return null;
      }
      if (collectionFactsList.size() == 0) {
        logger.debug("getNextPageOfFactIdsForCollection: collectionFactsList is empty for collectionId: " + collectionId + ", which is presumably unknown");
        return factIds;
      }

      for (Map<String, Object> item : collectionFactsList) {
        if (item == null) {
          logger.warn("getNextPageOfFactIdsForCollection: item is null, skipping");
          continue;
        }

        String itemId = getIdFromItem(item);
        if (itemId == null) {
          logger.warn("getNextPageOfFactIdsForCollection: itemId is null, skipping");
          continue;
        }

        String itemCollectionId = getCollectionIdFromItem(item);
        if (itemCollectionId == null) {
          logger.warn("getNextPageOfFactIdsForCollection: itemCollectionId is null, skipping");
          continue;
        }

        logger.debug("getNextPageOfFactIdsForCollection: itemId: " + itemId + ", collectionId: " + collectionId + ", itemCollectionId: " + itemCollectionId);

        // Try to ensure that we are only supplying fact IDs relevant to the
        // collection
        if (itemCollectionId.equals(collectionId))
          factIds.add(itemId);
      }
    } catch (Exception e) {
      logger.warn("getNextPageOfFactIdsForCollection: Exception during biobank import: " + Util.traceFromException(e));
      return null;
    }

    return factIds;
  }

  private String getIdFromItem(Map<String, Object> item) {
    if (item == null) {
      logger.warn("getIdFromItem: item is null, skipping");
      return null;
    }
    if (!item.containsKey("id")) {
      logger.warn("getIdFromItem: id key missing from item, skipping");
      return null;
    }

    String id = (String) item.get("id");

    if (id == null) {
      logger.warn("getIdFromItem: id is null, skipping");
      return null;
    }
    if (id.isEmpty()) {
      logger.warn("getIdFromItem: id is empty, skipping");
      return null;
    }

    return id;
  }

  private String getCollectionIdFromItem(Map<String, Object> item) {
    if (!item.containsKey("collection")) {
      logger.warn("getCollectionFromItem: id key missing from item");
      return null;
    }

    if (!(item.get("collection") instanceof Map)) {
      logger.warn("getCollectionFromItem: collection is not a map");
      return null;
    }

    Map<String, String> collection = ((Map<String, String>) item.get("collection"));
    if (!collection.containsKey("id")) {
      logger.warn("getCollectionFromItem: id key missing from collection");
      return null;
    }

    String id = collection.get("id");

    if (id == null) {
      logger.warn("getCollectionFromItem: collection id is null");
      return null;
    }
    if (id.isEmpty()) {
      logger.warn("getCollectionFromItem: collection id is empty");
      return null;
    }

    return id;
  }

  /**
   * Deletes facts from the Directory service based on a list of fact IDs.
   *
   * @param countryCode    e.g. DE.
   * @param factIds   The list of fact IDs to be deleted.
   * @return An OperationOutcome indicating the success or failure of the deletion.
   */
  @Override
  protected boolean deleteFactsByIds(String countryCode, List<String> factIds) {
    if (factIds.size() == 0)
      // Nothing to delete
      return true;

    logger.info("deleteFactsByIds: countryCode: " + countryCode);

    for (String factId : factIds)
      if (!deleteFactById(countryCode, factId))
        return false;

    return true;
  }

  protected boolean deleteFactById(String countryCode, String factId) {
    try {
      String field = "delete( CollectionFacts: { id: \"" + factId + "\" } ) { message }";
      JsonObject result = submitMutation(getDatabaseEricEndpoint(countryCode), field);

      if (result == null) {
        logger.warn("deleteFactById: result is null");
        return false;
      }
    } catch (Exception e) {
      logger.warn("deleteFactById: Exception during fact deletion: " + Util.traceFromException(e));
      return false;
    }

    return true;
  }

  /**
   * Checks if a given diagnosis code is a valid ICD value by querying the Directory service.
   *
   * @param diagnosis The diagnosis code to be validated.
   * @return true if the diagnosis code is a valid ICD value, false if not, or if an error condition was encountered.
   */
  public boolean isValidIcdValue(String diagnosis) {
    if (mockDirectory)
      return true;

    try {
      List<Map<String, Object>> diseaseTypeList = directoryCallsGraphql.runGraphqlQueryReturnList(directoryEndpointsGraphql.getDatabaseDirectoryOntologiesEndpoint(), "DiseaseTypes", "filter: { name: { equals: \"" + diagnosis + "\" } }", new ArrayList<>(List.of("name")));
      if (diseaseTypeList == null) {
        logger.warn("isValidIcdValue: diseaseTypeList is null for diagnosis: " + diagnosis + ", there may be a problem");
        return false;
      }
      if (diseaseTypeList.size() == 0)
        // diseaseTypeList is empty for diagnosis, which is presumably unknown");
        return false;

      Map<String, Object> item = diseaseTypeList.get(0);

      if (item == null) {
        logger.warn("isValidIcdValue: first item in list of disease types is null!");
        return false;
      }

      if (!item.containsKey("name")) {
        logger.warn("isValidIcdValue: no name element found in item: " + Util.jsonStringFomObject(item));
        return false;
      }

      String name = (String) item.get("name");
      if (name.equals(diagnosis)) {
        return true;
      }

      logger.warn("isValidIcdValue: name: " + name + " does not equal diagnosis: " + diagnosis);
    } catch (Exception e) {
      logger.warn("isValidIcdValue: Exception during disease code check: " + Util.traceFromException(e));
    }

    return false;
  }

  /**
   * Retrieves the database endpoint for the ERIC database API based on the country code.
   * <p>
   * Uses a heuristic that looks through the available databases at the Directory and
   * builds an endpoint from the most plausible one.
   *
   * @param countryCode The country code used to determine the database endpoint.
   * @return The database endpoint for the ERIC database API, or null if no valid endpoint is found.
   */
  private String getDatabaseEricEndpoint(String countryCode) {
    if (databaseEricEndpointMap.containsKey(countryCode))
      return databaseEricEndpointMap.get(countryCode);

    try {
      List<String> databases = getDatabases();

      if (databases == null)  {
        logger.warn("getDatabaseEricEndpoint: databases is null");
        return null;
      }

      if (databases.size() == 0) {
        logger.warn("getDatabaseEricEndpoint: databases is empty");
        return null;
      }

      logger.info("getDatabaseEricEndpoint: databases: " + Util.jsonStringFomObject(databases));

      String database;
      String databaseEricEndpoint;

      // If there is a database called e.g. ERIC-DE, use that.
      logger.info("getDatabaseEricEndpoint: If there is a database called e.g. ERIC-DE, use that.");
      database = "ERIC-" + countryCode;
      if (databases.contains(database)) {
        databaseEricEndpoint = database + directoryEndpointsGraphql.getApiEndpoint();
        if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
          logger.info("getDatabaseEricEndpoint: database " + database + " is a valid endpoint");
          databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
          return databaseEricEndpoint;
        }
      }

      // Look to see if there is a database that ends with the country code and use if found
      logger.info("getDatabaseEricEndpoint: Look to see if there is a database that ends with the country code and use if found");
      for (String db : databases) {
        if (db.endsWith("-" + countryCode)) {
          databaseEricEndpoint = db + directoryEndpointsGraphql.getApiEndpoint();
          if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
            logger.info("getDatabaseEricEndpoint: database " + db + " is a valid endpoint");
            databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
            return databaseEricEndpoint;
          }
        }
      }

      // If there is a database called BBMRI-ERIC, use that.
      logger.info("getDatabaseEricEndpoint: If there is a database called BBMRI-ERIC, use that.");
      database = "BBMRI-ERIC";
      if (databases.contains(database)) {
        databaseEricEndpoint = database + directoryEndpointsGraphql.getApiEndpoint();
        if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
          logger.info("getDatabaseEricEndpoint: database " + database + " is a valid endpoint");
          databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
          return databaseEricEndpoint;
        }
      }

      // If there is a database called ERIC, use that.
      logger.info("getDatabaseEricEndpoint: If there is a database called ERIC, use that.");
      database = "ERIC";
      if (databases.contains(database)) {
        databaseEricEndpoint = database + directoryEndpointsGraphql.getApiEndpoint();
        if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
          logger.info("getDatabaseEricEndpoint: database " + database + " is a valid endpoint");
          databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
          return databaseEricEndpoint;
        }
      }

      // If there is a database with "ERIC" in its name, use that.
      logger.info("getDatabaseEricEndpoint: If there is a database with \"ERIC\" in its name, use that.");
      for (String db : databases) {
        if (db.contains("ERIC")) {
          databaseEricEndpoint = db + directoryEndpointsGraphql.getApiEndpoint();
          if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
            logger.info("getDatabaseEricEndpoint: database " + db + " is a valid endpoint");
            databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
            return databaseEricEndpoint;
          }
        }
      }

      // If there is a database called BBMRI, use that.
      logger.info("getDatabaseEricEndpoint: If there is a database called BBMRI, use that.");
      database = "BBMRI";
      if (databases.contains(database)) {
        databaseEricEndpoint = database + directoryEndpointsGraphql.getApiEndpoint();
        if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
          logger.info("getDatabaseEricEndpoint: database " + database + " is a valid endpoint");
          databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
          return databaseEricEndpoint;
        }
      }

      // If there is a database with "BBMRI" in its name, use that.
      logger.info("getDatabaseEricEndpoint: If there is a database with \"BBMRI\" in its name, use that.");
      for (String db : databases) {
        if (db.contains("BBMRI")) {
          databaseEricEndpoint = db + directoryEndpointsGraphql.getApiEndpoint();
          if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
            logger.info("getDatabaseEricEndpoint: database " + db + " is a valid endpoint");
            databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
            return databaseEricEndpoint;
          }
        }
      }

      // We are scraping the barrel here. Pick a database whose name is not an already known
      // non-ERIC database.
      logger.info("getDatabaseEricEndpoint: Pick a database whose name is not an already known non-ERIC database.");
      for (String db : databases) {
        if (!db.equals("pet store") && !db.equals("TestPet") && !db.equals("DirectoryOntologies") && !db.equals("_SYSTEM_")) { // non-ERIC DBs
          databaseEricEndpoint = db + directoryEndpointsGraphql.getApiEndpoint();
          if (isValidDatabaseEndpoint(databaseEricEndpoint)) {
            logger.info("getDatabaseEricEndpoint: database " + db + " is a valid endpoint");
            databaseEricEndpointMap.put(countryCode, databaseEricEndpoint);
            return databaseEricEndpoint;
          }
        }
      }
    } catch (Exception e) {
      logger.warn("getDatabaseEricEndpoint: problem while trying to find suitable Directory database, exception: " + Util.traceFromException(e));
    }

    logger.warn("getDatabaseEricEndpoint: no database found for country code: " + countryCode);
    return null;
  }

  /**
   * Checks the given database to see if it conforms to the BBMRI standards.
   * It needs to posssess the tables Collections, CollectionFacts and Biobanks.
   * Additionally, Collections and Biobanks should contain at least one item
   * each.
   *
   * @return true if valid.
   */
  private boolean isValidDatabaseEndpoint(String databaseEndpoint) {
    logger.info("isValidDatabaseEndpoint: databaseEndpoint: " + databaseEndpoint);

    boolean validEndpoint = false;

    try {
      String graphqlCommand = "query {" +
              "  Collections {\n" +
              "    id\n" +
              "  }\n" +
              "  CollectionFacts {\n" +
              "    id\n" +
              "  }\n" +
              "  Biobanks {\n" +
              "    id\n" +
              "  }\n" +
              "}";

      JsonObject data = directoryCallsGraphql.runGraphqlCommand(databaseEndpoint, graphqlCommand);
      if (data == null)
        logger.info("isValidDatabaseEndpoint: data is null, this is not a valid endpoint");
      else {
        logger.info("isValidDatabaseEndpoint: data is not null");
        List<String> collectionIds = extractIdsFromJsonObjectForField(data, "Collections");
        List<String> collectionFactIds = extractIdsFromJsonObjectForField(data, "CollectionFacts");
        List<String> biobankIds = extractIdsFromJsonObjectForField(data, "Biobanks");

        if (collectionFactIds == null)
          logger.info("isValidDatabaseEndpoint: collectionFactIds == null");
        else if (collectionFactIds.size() == 0)
          logger.info("isValidDatabaseEndpoint: collectionFactIds is empty");

        if (collectionIds == null || biobankIds == null) {
          if (collectionIds == null)
            logger.info("isValidDatabaseEndpoint: collectionIds == null");
          if (biobankIds == null)
            logger.info("isValidDatabaseEndpoint: biobankIds == null");
        } else {
          logger.info("isValidDatabaseEndpoint: collectionIds count: " + collectionIds.size() + ", biobankIds count: " + biobankIds.size());
          if (collectionFactIds != null)
            logger.info("isValidDatabaseEndpoint: collectionFactIds count: " + collectionFactIds.size());

          if (collectionIds.size() == 0)
            logger.info("isValidDatabaseEndpoint: collectionIds is empty");
          if (biobankIds.size() == 0)
            logger.info("isValidDatabaseEndpoint: biobankIds is empty");

          if (collectionIds.size() > 0 && biobankIds.size() > 0)
            validEndpoint = true;
        }
      }
    } catch (Exception e) {
      logger.warn("isValidDatabaseEndpoint: error getting data from Molgenis via GraphQL");
      logger.warn("isValidDatabaseEndpoint: exception: " + Util.traceFromException(e));
    }

    if (validEndpoint)
      logger.info("isValidDatabaseEndpoint: endpoint " + databaseEndpoint + " is valid");
    else
      logger.info("isValidDatabaseEndpoint: endpoint " + databaseEndpoint + " is NOT valid");

    return validEndpoint;
  }

  private List<String> extractIdsFromJsonObjectForField(JsonObject data, String field) {
    if (data == null) {
      logger.warn("extractIdsFromJsonObjectForField: data is null");
      return null;
    }

    try {
      JsonArray arr = data.getAsJsonArray(field);
      if (arr == null) {
        logger.warn("extractIdsFromJsonObjectForField: arr is null for field: " + field + ", maybe this field does not exist?");
        return null;
      }

      List<String> result = new ArrayList<>();
      for (JsonElement el : arr) {
        JsonObject obj = el.getAsJsonObject();
        if (obj.has("id") && !obj.get("id").isJsonNull()) {
          result.add(obj.get("id").getAsString());
        }
      }

      return result;
    } catch (Exception e) {
      logger.warn("extractIdsFromJsonObjectForField: exception: " + Util.traceFromException(e));
    }

    return null;
  }

  /**
   * Retrieves a list of database labels from the Directory.
   *
   * <p>This method sends a GraphQL query to fetch the available database schemas.
   * It parses the response and extracts the "label" field from each schema object.
   * If the response structure is unexpected or data is missing, warnings are logged
   * and the method returns {@code null}.
   *
   * @return a list of database labels, or {@code null} if an error occurs or the response
   *         does not contain the expected data structure
   */
  public List<String> getDatabases() {
    // Try to get all databases
    String graphqlCommand = "{ _schemas { label } }";

    JsonObject data = directoryCallsGraphql.runGraphqlCommand((new DirectoryEndpointsGraphql()).getApiEndpoint(), graphqlCommand);

    if (data == null) {
      logger.warn("getDatabases: data is null");
      return null;
    }

    if (!data.has("_schemas")) {
      logger.warn("getDatabases: data has no _schemas element");
      return null;
    }

    if (!data.get("_schemas").isJsonArray()) {
      logger.warn("getDatabases: data._schemas is not a JsonArray");
      return null;
    }

    JsonArray schemas = data.get("_schemas").getAsJsonArray();

    List<String> databases = new ArrayList<>();

    for (JsonElement schema : schemas) {
      if (!schema.isJsonObject()) {
        logger.warn("getDatabases: schema is not a JsonObject, skipping");
        continue;
      }

      if (!schema.getAsJsonObject().has("label")) {
        logger.warn("getDatabases: schema has no label element");
        return null;
      }

      String label = schema.getAsJsonObject().get("label").getAsString();
      databases.add(label);
    }

    return databases;
  }

  /**
   * Fetch all collection IDs known to the Directory.
   * @param countryCode E.g. "DE"
   * @return
   */
  @Override
  public List<String> fetchKnownCollectionIds(String countryCode) {
    if (mockDirectory) {
      // Dummy return if we're in mock mode
      return null;
    }

    login();

    String graphqlCommand = "query {" +
            "  Collections {\n" +
            "    id\n" +
            "    name\n" +
            "  }\n" +
            "}";

    List<Map<String, Object>> collectionsList = directoryCallsGraphql.runGraphqlQueryReturnList(getDatabaseEricEndpoint(countryCode), graphqlCommand);
    if (collectionsList == null) {
      logger.warn("generateCollections: biobankList list is null");
      return null;
    }
    if (collectionsList.size() == 0) {
      logger.warn("generateCollections: collectionFactsList list is empty");
      return new ArrayList<String>();
    }

    List<String> collectionIds = new ArrayList<>();
    for (Map<String, Object> collection : collectionsList) {
      String collectionId = (String) collection.get("id");
      collectionIds.add(collectionId);
    }

    return collectionIds;
  }
}
