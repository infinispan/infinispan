package org.infinispan.server.configuration;

import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

import org.infinispan.commons.configuration.io.ConfigurationResourceResolvers;
import org.infinispan.commons.configuration.io.NamingStrategy;
import org.infinispan.commons.configuration.io.PropertyReplacer;
import org.infinispan.commons.configuration.io.yaml.YamlConfigurationReader;
import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.commons.util.FileLookupFactory;
import org.infinispan.commons.util.Version;

/**
 * Duplicate of {@code org.infinispan.configuration.serializer.JsonSchemaValidator} for the server module.
 * Kept separate to avoid cross-module test-jar dependencies.
 */
public final class JsonSchemaValidator {

   private static final Map<String, Json.Schema> SCHEMA_CACHE = new ConcurrentHashMap<>();

   private JsonSchemaValidator() {}

   public static void validateJsonString(String jsonString, String schemaResource) {
      Json json = Json.read(jsonString);
      validate(json, schemaResource);
   }

   public static void validate(Json json, String schemaResource) {
      Json.Schema schema = loadSchema(schemaResource);
      Json result = schema.validate(json);
      boolean ok = result.at("ok") != null && result.at("ok").asBoolean();
      if (!ok) {
         Json errors = result.at("errors");
         StringBuilder sb = new StringBuilder();
         sb.append("JSON validation against ").append(schemaResource).append(" failed:\n");
         sb.append("Document: ").append(json.toPrettyString()).append("\n");
         if (errors != null && errors.isArray()) {
            for (Json e : errors.asJsonList()) {
               sb.append("  - ").append(e).append("\n");
            }
         } else {
            sb.append(result.toPrettyString());
         }
         throw new AssertionError(sb.toString());
      }
   }

   public static void validateYamlString(String yamlString, String schemaResource) {
      Json json = yamlToJson(yamlString);
      validate(json, schemaResource);
   }

   public static Json yamlToJson(String yamlString) {
      try (YamlConfigurationReader reader = new YamlConfigurationReader(
            new StringReader(yamlString),
            ConfigurationResourceResolvers.DEFAULT,
            new Properties(),
            PropertyReplacer.DEFAULT,
            NamingStrategy.KEBAB_CASE)) {
         Map<String, Object> map = reader.asMap();
         Object converted = convertKeysToKebab(map);
         @SuppressWarnings("unchecked")
         Map<String, Object> convertedMap = (Map<String, Object>) converted;
         return Json.make(convertedMap);
      }
   }

   @SuppressWarnings("unchecked")
   private static Object convertKeysToKebab(Object obj) {
      if (obj instanceof Map) {
         Map<String, Object> map = (Map<String, Object>) obj;
         Map<String, Object> out = new LinkedHashMap<>();
         for (Map.Entry<String, Object> e : map.entrySet()) {
            String kebab = NamingStrategy.KEBAB_CASE.convert(e.getKey());
            out.put(kebab, convertKeysToKebab(e.getValue()));
         }
         return out;
      } else if (obj instanceof List) {
         List<Object> list = (List<Object>) obj;
         List<Object> out = new ArrayList<>(list.size());
         for (Object o : list) out.add(convertKeysToKebab(o));
         return out;
      } else {
         return obj;
      }
   }

   private static Json.Schema loadSchema(String schemaResource) {
      return SCHEMA_CACHE.computeIfAbsent(schemaResource, JsonSchemaValidator::loadSchemaUncached);
   }

   private static Json.Schema loadSchemaUncached(String schemaResource) {
      InputStream is = FileLookupFactory.newInstance().lookupFile(schemaResource, Thread.currentThread().getContextClassLoader());
      if (is == null) {
         is = Thread.currentThread().getContextClassLoader().getResourceAsStream(schemaResource);
      }
      if (is == null) {
         String alt = schemaResource.startsWith("schema/") ? schemaResource : "schema/" + schemaResource;
         is = Thread.currentThread().getContextClassLoader().getResourceAsStream(alt);
      }
      if (is == null) {
         throw new IllegalArgumentException("Schema resource not found: " + schemaResource);
      }
      try (InputStream closeable = is) {
         String jsonStr = new String(closeable.readAllBytes(), StandardCharsets.UTF_8);
         Json schemaJson = Json.read(jsonStr);
         makeLenient(schemaJson);
         resolveExternalRefs(schemaJson, new ConcurrentHashMap<>());
         normalizeBooleanSchemas(schemaJson);
         relaxIntegerTypes(schemaJson);
         return Json.schema(schemaJson);
      } catch (IOException e) {
         throw new RuntimeException("Failed to load schema: " + schemaResource, e);
      }
   }

   private static void resolveExternalRefs(Json node, Map<String, Json> cache) {
      if (node == null) return;
      if (node.isObject()) {
         if (node.has("$ref") && node.at("$ref").isString()) {
            String ref = node.at("$ref").asString();
            if (!ref.startsWith("#")) {
               Json resolved = loadExternalRef(ref, cache);
               if (resolved != null) {
                  boolean onlyRef = node.asJsonMap().size() == 1;
                  if (onlyRef) {
                     List<String> keys = new ArrayList<>(node.asJsonMap().keySet());
                     for (String k : keys) node.delAt(k);
                     for (Map.Entry<String, Json> e : resolved.asJsonMap().entrySet()) {
                        node.set(e.getKey(), e.getValue().dup());
                     }
                     resolveExternalRefs(node, cache);
                     return;
                  }
               }
            }
         }
         for (Map.Entry<String, Json> e : new ArrayList<>(node.asJsonMap().entrySet())) {
            resolveExternalRefs(e.getValue(), cache);
         }
      } else if (node.isArray()) {
         for (Json el : node.asJsonList()) {
            resolveExternalRefs(el, cache);
         }
      }
   }

   private static Json loadExternalRef(String ref, Map<String, Json> cache) {
      String filePart = ref;
      String fragment = null;
      int hash = ref.indexOf('#');
      if (hash >= 0) {
         filePart = ref.substring(0, hash);
         fragment = ref.substring(hash);
      }
      if (filePart.isEmpty()) return null;
      String fileName = filePart.contains("/") ? filePart.substring(filePart.lastIndexOf('/') + 1) : filePart;
      Json externalSchema = cache.computeIfAbsent(fileName, k -> {
         Json loaded = loadSchemaJsonByFileName(k);
         if (loaded != null) {
            makeLenient(loaded);
            resolveExternalRefs(loaded, cache);
         }
         return loaded;
      });
      if (externalSchema == null) return null;
      if (fragment != null && !fragment.isEmpty()) {
         String pointer = fragment.startsWith("#") ? fragment.substring(1) : fragment;
         return resolvePointer(pointer, externalSchema).dup();
      }
      return externalSchema.dup();
   }

   private static void makeLenient(Json schemaJson) {
      Json defs = schemaJson.at("$defs");
      if (defs != null && defs.isObject()) {
         Json cacheContainer = defs.at("CacheContainer");
         if (cacheContainer != null && cacheContainer.isObject()) {
            if (cacheContainer.has("additionalProperties")) {
               Json ap = cacheContainer.at("additionalProperties");
               if (ap.isBoolean() && !ap.asBoolean()) {
                  cacheContainer.set("additionalProperties", true);
               }
            }
         }
         Json infinispan = defs.at("Infinispan");
         if (infinispan != null && infinispan.isObject()) {
            if (infinispan.has("additionalProperties")) {
               Json ap = infinispan.at("additionalProperties");
               if (ap.isBoolean() && !ap.asBoolean()) {
                  infinispan.set("additionalProperties", true);
               }
            }
         }
      }
      if (schemaJson.has("properties") && schemaJson.at("properties").isObject()) {
         Json props = schemaJson.at("properties");
         if (props.has("server")) {
            if (schemaJson.has("additionalProperties") && schemaJson.at("additionalProperties").isBoolean() && !schemaJson.at("additionalProperties").asBoolean()) {
               schemaJson.set("additionalProperties", true);
            }
         }
         if (props.has("infinispan")) {
            if (schemaJson.has("additionalProperties") && schemaJson.at("additionalProperties").isBoolean() && !schemaJson.at("additionalProperties").asBoolean()) {
               schemaJson.set("additionalProperties", true);
            }
         }
      }
   }

   public static void validateServerDocument(String jsonString) {
      Json json = Json.read(jsonString);
      // The server JSON is {"infinispan": {"cache-container":..., "jgroups":..., "server":...}} at top-level
      // Extract server part if present inside infinispan
      Json infinispan = json.at("infinispan");
      if (infinispan != null && infinispan.isObject() && infinispan.has("server")) {
         Json serverPart = infinispan.at("server");
         Json serverDoc = Json.object("server", serverPart);
         validate(serverDoc, currentServerSchema());
         // Also validate the outer infinispan document (with lenient core schema that allows server)
         validate(json, currentCoreSchema());
      } else if (json.has("server")) {
         Json serverDoc = Json.object("server", json.at("server"));
         validate(serverDoc, currentServerSchema());
         if (json.has("infinispan")) {
            Json infinispanDoc = Json.object("infinispan", json.at("infinispan"));
            validate(infinispanDoc, currentCoreSchema());
         }
      } else if (json.has("infinispan")) {
         validate(json, currentCoreSchema());
      } else {
         validate(json, currentServerSchema());
      }
   }

   public static void validateServerYamlDocument(String yamlString) {
      Json json = yamlToJson(yamlString);
      Json infinispan = json.at("infinispan");
      if (infinispan != null && infinispan.isObject() && infinispan.has("server")) {
         Json serverPart = infinispan.at("server");
         Json serverDoc = Json.object("server", serverPart);
         validate(serverDoc, currentServerSchema());
         validate(json, currentCoreSchema());
      } else if (json.has("server")) {
         Json serverDoc = Json.object("server", json.at("server"));
         validate(serverDoc, currentServerSchema());
         if (json.has("infinispan")) {
            Json infinispanDoc = Json.object("infinispan", json.at("infinispan"));
            validate(infinispanDoc, currentCoreSchema());
         }
      } else if (json.has("infinispan")) {
         validate(json, currentCoreSchema());
      } else {
         validate(json, currentServerSchema());
      }
   }

   private static void normalizeBooleanSchemas(Json node) {
      if (node == null) return;
      if (node.isObject()) {
         if (node.has("properties") && node.at("properties").isObject()) {
            Json props = node.at("properties");
            for (Map.Entry<String, Json> e : new ArrayList<>(props.asJsonMap().entrySet())) {
               Json val = e.getValue();
               if (val.isBoolean()) {
                  props.set(e.getKey(), Json.object());
               } else {
                  normalizeBooleanSchemas(val);
               }
            }
         }
         for (Map.Entry<String, Json> e : new ArrayList<>(node.asJsonMap().entrySet())) {
            if ("properties".equals(e.getKey())) continue;
            normalizeBooleanSchemas(e.getValue());
         }
      } else if (node.isArray()) {
         for (Json el : node.asJsonList()) normalizeBooleanSchemas(el);
      }
   }

   private static void relaxIntegerTypes(Json node) {
      if (node == null) return;
      if (node.isObject()) {
         if (node.has("type")) {
            Json t = node.at("type");
            if (t.isString()) {
               String type = t.asString();
               if ("integer".equals(type) || "number".equals(type) || "boolean".equals(type)) {
                  node.set("type", Json.array(type, "string"));
               } else if ("object".equals(type)) {
                  node.set("type", Json.array(type, "null", "array"));
               } else if ("array".equals(type)) {
                  node.set("type", Json.array(type, "object", "null"));
               }
            } else if (t.isArray()) {
               List<Json> types = t.asJsonList();
               boolean hasString = false, hasNull = false, hasArray = false, hasObject = false;
               for (Json v : types) {
                  if (v.isString()) {
                     if ("string".equals(v.asString())) hasString = true;
                     if ("null".equals(v.asString())) hasNull = true;
                     if ("array".equals(v.asString())) hasArray = true;
                     if ("object".equals(v.asString())) hasObject = true;
                  }
               }
               if (!hasString) {
                  boolean hasNumericOrBoolean = false;
                  for (Json v : types) {
                     if (v.isString() && ("integer".equals(v.asString()) || "number".equals(v.asString()) || "boolean".equals(v.asString()))) {
                        hasNumericOrBoolean = true;
                        break;
                     }
                  }
                  if (hasNumericOrBoolean) {
                     t.asJsonList().add(Json.make("string"));
                  }
               }
               if (!hasNull) {
                  for (Json v : types) if (v.isString() && "object".equals(v.asString())) hasObject = true;
                  if (hasObject) t.asJsonList().add(Json.make("null"));
               }
               if (!hasArray && hasObject) {
                  t.asJsonList().add(Json.make("array"));
               }
               if (!hasObject && hasArray) {
                  t.asJsonList().add(Json.make("object"));
               }
            }
         }
         for (Map.Entry<String, Json> e : new ArrayList<>(node.asJsonMap().entrySet())) {
            relaxIntegerTypes(e.getValue());
         }
      } else if (node.isArray()) {
         for (Json el : node.asJsonList()) relaxIntegerTypes(el);
      }
   }

   private static Json resolvePointer(String pointer, Json top) {
      String[] parts = pointer.split("/");
      Json result = top;
      for (String p : parts) {
         if (p.isEmpty()) continue;
         p = p.replace("~1", "/").replace("~0", "~");
         if (result.isArray()) {
            result = result.at(Integer.parseInt(p));
         } else if (result.isObject()) {
            result = result.at(p);
         } else {
            throw new RuntimeException("Can't resolve pointer " + pointer + " on document " + top.toString(200));
         }
         if (result == null) throw new RuntimeException("Can't resolve pointer " + pointer + " on document " + top.toString(200));
      }
      return result;
   }

   private static Json loadSchemaJsonByFileName(String fileName) {
      String baseName = fileName;
      if (baseName.endsWith(".json")) baseName = baseName.substring(0, baseName.length() - 5);
      String[] candidates = buildCandidates(baseName, fileName);
      ClassLoader cl = Thread.currentThread().getContextClassLoader();
      for (String cand : candidates) {
         InputStream is = cl.getResourceAsStream(cand);
         if (is == null) {
            is = FileLookupFactory.newInstance().lookupFile(cand, cl);
         }
         if (is != null) {
            try (InputStream closeable2 = is) {
               String s = new String(closeable2.readAllBytes(), StandardCharsets.UTF_8);
               return Json.read(s);
            } catch (IOException e) {
               throw new RuntimeException(e);
            }
         }
      }
      return null;
   }

   private static String[] buildCandidates(String baseName, String fileName) {
      String version = Version.getMajorMinor();
      String jgroupsVersion = "5.5";
      List<String> cands = new ArrayList<>();
      if (fileName.endsWith(".json")) {
         cands.add("schema/" + fileName);
      }
      cands.add("schema/" + baseName + ".json");
      cands.add("schema/" + baseName + "-" + version + ".json");
      cands.add("schema/" + baseName + "-" + jgroupsVersion + ".json");
      cands.add(baseName + ".json");
      cands.add(baseName + "-" + version + ".json");
      return cands.toArray(new String[0]);
   }

   public static String currentCoreSchema() {
      return "schema/infinispan-config-" + Version.getMajorMinor() + ".json";
   }

   public static String currentServerSchema() {
      return "schema/infinispan-server-" + Version.getMajorMinor() + ".json";
   }

   public static String currentJGroupsSchema() {
      return "schema/jgroups-config-5.5.json";
   }
}
