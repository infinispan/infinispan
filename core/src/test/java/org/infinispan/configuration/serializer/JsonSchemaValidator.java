package org.infinispan.configuration.serializer;

import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import org.infinispan.commons.configuration.io.ConfigurationResourceResolvers;
import org.infinispan.commons.configuration.io.NamingStrategy;
import org.infinispan.commons.configuration.io.PropertyReplacer;
import org.infinispan.commons.configuration.io.yaml.YamlConfigurationReader;
import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.commons.util.FileLookupFactory;
import org.infinispan.commons.util.Version;

/**
 * Utility to validate generated JSON/YAML configuration against the JSON schemas shipped with Infinispan.
 * <p>
 * Uses the internal {@link Json#schema(Json, URI)} validator (mjson) with a classpath-based URI resolver so that
 * cross-file {@code $ref}s (e.g. {@code infinispan-config-16.4.json#/$defs/AbstractStore} or
 * {@code https://infinispan.org/infinispan-config}) are resolved from the {@code schema/} classpath resources.
 * <p>
 * The validator is intentionally lenient for {@code CacheContainer.additionalProperties}: the shipped core schema sets
 * {@code additionalProperties: false} which would reject legitimate extension elements (counters, anchored keys, etc.)
 * that are allowed by the XSD via {@code xs:any}. For validation we relax that restriction so that extension tests
 * can still be validated against the core schema.
 * <p>
 * mjson does not implement the 2020-12 {@code unevaluatedProperties} keyword, which the core schema uses (for example
 * on {@code LocalCache}, {@code DistributedCache}, {@code FileStore} and {@code CustomStore}) to reject misspelled
 * properties. After the mjson validation passes, this class runs its own pass over the document that collects the
 * properties evaluated by {@code properties}, {@code patternProperties}, {@code additionalProperties}, {@code $ref},
 * {@code allOf}, {@code anyOf}, {@code oneOf}, {@code if}/{@code then}/{@code else} and {@code dependentSchemas}, and
 * reports any property that is not covered where {@code unevaluatedProperties} is {@code false}.
 */
public final class JsonSchemaValidator {

   private static final Map<String, LoadedSchema> SCHEMA_CACHE = new ConcurrentHashMap<>();

   /**
    * A compiled mjson schema together with the prepared schema document, which the {@code unevaluatedProperties} pass
    * walks.
    */
   private record LoadedSchema(Json.Schema schema, Json json) {
   }

   private JsonSchemaValidator() {}

   public static void validateJsonString(String jsonString, String schemaResource) {
      Json json = Json.read(jsonString);
      validate(json, schemaResource);
   }

   public static void validate(Json json, String schemaResource) {
      LoadedSchema loaded = loadSchema(schemaResource);
      Json result = loaded.schema().validate(json);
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
      Set<String> unevaluated = new UnevaluatedPropertiesCheck(loaded.json()).check(json);
      if (!unevaluated.isEmpty()) {
         StringBuilder sb = new StringBuilder();
         sb.append("JSON validation against ").append(schemaResource).append(" failed:\n");
         sb.append("Document: ").append(json.toPrettyString()).append("\n");
         for (String e : unevaluated) {
            sb.append("  - ").append(e).append("\n");
         }
         throw new AssertionError(sb.toString());
      }
   }

   public static void validateYamlString(String yamlString, String schemaResource) {
      Json json = yamlToJson(yamlString);
      validate(json, schemaResource);
   }

   public static Json yamlToJson(String yamlString) {
      // Use the same parser the runtime uses, but we need a Json representation.
      // YamlConfigurationReader.asMap() returns a Map<String,Object> with original YAML keys (camelCase).
      // Convert those keys to kebab-case to match the JSON schema expectations.
      try (YamlConfigurationReader reader = new YamlConfigurationReader(
            new StringReader(yamlString),
            ConfigurationResourceResolvers.DEFAULT,
            new Properties(),
            PropertyReplacer.DEFAULT,
            NamingStrategy.KEBAB_CASE)) {
         // Force the reader to load the tree so asMap() is populated.
         // The constructor already does loadTree(), so we can directly call asMap().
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

   private static LoadedSchema loadSchema(String schemaResource) {
      return SCHEMA_CACHE.computeIfAbsent(schemaResource, JsonSchemaValidator::loadSchemaUncached);
   }

   private static LoadedSchema loadSchemaUncached(String schemaResource) {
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
         // Json.schema works on its own copy, so schemaJson stays as prepared for the unevaluatedProperties pass
         return new LoadedSchema(Json.schema(schemaJson), schemaJson);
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
               // External reference
               Json resolved = loadExternalRef(ref, cache);
               if (resolved != null) {
                  // Replace this node's content with the resolved schema (keeping any sibling keys except $ref)
                  // For simplicity, if the object has only $ref, replace entirely; otherwise merge.
                  boolean onlyRef = node.asJsonMap().size() == 1;
                  if (onlyRef) {
                     // Clear and copy all properties from resolved
                     // We need to replace the node's map entries. Since Json object is mutable, we can clear and put.
                     // Json API: we can delAt for each key, then set from resolved.
                     List<String> keys = new ArrayList<>(node.asJsonMap().keySet());
                     for (String k : keys) node.delAt(k);
                     for (Map.Entry<String, Json> e : resolved.asJsonMap().entrySet()) {
                        node.set(e.getKey(), e.getValue().dup());
                     }
                     // Recurse into the newly inlined content
                     resolveExternalRefs(node, cache);
                     return;
                  }
               }
            }
         }
         // Recurse into properties and $defs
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
         fragment = ref.substring(hash); // includes '#'
      }
      if (filePart.isEmpty()) return null;
      String fileName = filePart.contains("/") ? filePart.substring(filePart.lastIndexOf('/') + 1) : filePart;
      Json externalSchema = cache.computeIfAbsent(fileName, k -> {
         Json loaded = loadSchemaJsonByFileName(k);
         if (loaded != null) {
            makeLenient(loaded);
            // Also resolve its external refs recursively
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
         if (props.has("infinispan") || props.has("server")) {
            if (schemaJson.has("additionalProperties") && schemaJson.at("additionalProperties").isBoolean() && !schemaJson.at("additionalProperties").asBoolean()) {
               schemaJson.set("additionalProperties", true);
            }
         }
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
                  if (hasNumericOrBoolean) t.asJsonList().add(Json.make("string"));
               }
               if (!hasNull && hasObject) t.asJsonList().add(Json.make("null"));
               if (!hasArray && hasObject) t.asJsonList().add(Json.make("array"));
               if (!hasObject && hasArray) t.asJsonList().add(Json.make("object"));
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
      // fileName may already contain ".json" or not
      String baseName = fileName;
      if (baseName.endsWith(".json")) baseName = baseName.substring(0, baseName.length() - 5);
      // Try direct file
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
      // If fileName already contains version (e.g. infinispan-config-16.4.json) keep it
      // Otherwise try with current version suffixes
      String version = Version.getMajorMinor(); // e.g. "16.4"
      String jgroupsVersion = "5.5"; // from build/configuration pom.xml property jgroups.schema.version
      List<String> cands = new ArrayList<>();
      if (fileName.endsWith(".json")) {
         cands.add("schema/" + fileName);
      }
      // baseName without version
      cands.add("schema/" + baseName + ".json");
      cands.add("schema/" + baseName + "-" + version + ".json");
      cands.add("schema/" + baseName + "-" + jgroupsVersion + ".json");
      // For schemas like infinispan-config-16.4.json, baseName is already versioned; try that too
      // Also try without schema/ prefix for FileLookup
      cands.add(baseName + ".json");
      cands.add(baseName + "-" + version + ".json");
      return cands.toArray(new String[0]);
   }

   /**
    * Enforces {@code unevaluatedProperties}, which mjson ignores.
    * <p>
    * For each object in the document, the properties that the applicable schema "evaluates" are collected following
    * the JSON Schema 2020-12 rules: {@code properties}, {@code patternProperties} and {@code additionalProperties} of
    * the schema itself, plus those of the subschemas it applies in place ({@code $ref}, {@code allOf}, the
    * {@code anyOf}/{@code oneOf} branches that the value is valid against, {@code if}/{@code then}/{@code else} and
    * {@code dependentSchemas}). When the schema has {@code unevaluatedProperties: false}, any other property is reported.
    * When {@code unevaluatedProperties} is a schema, the remaining properties are checked against it.
    * <p>
    * Which {@code anyOf}/{@code oneOf}/{@code if} branch applies is decided by mjson, so it does not take
    * {@code unevaluatedProperties} of the branch itself into account. The core schema only uses {@code $ref} and
    * {@code allOf} around {@code unevaluatedProperties}, so this does not affect it.
    * <p>
    * Local {@code $ref}s ({@code #/...}) are resolved against the root schema. External {@code $ref}s have already been
    * inlined by {@link #resolveExternalRefs(Json, Map)}; local references inside that inlined content point into their
    * own file and are skipped.
    */
   static final class UnevaluatedPropertiesCheck {
      private final Json root;
      private final Set<String> errors = new LinkedHashSet<>();
      private final Map<Json, Json.Schema> branchSchemas = new IdentityHashMap<>();
      private final Map<String, Pattern> patterns = new ConcurrentHashMap<>();
      // Guards against walking the same (schema, value) pair twice through recursive $refs
      private final Set<Visit> visiting = new HashSet<>();

      private record Visit(Json schema, Json value) {
         @Override
         public boolean equals(Object o) {
            return o instanceof Visit v && v.schema == schema && v.value == value;
         }

         @Override
         public int hashCode() {
            return System.identityHashCode(schema) * 31 + System.identityHashCode(value);
         }
      }

      UnevaluatedPropertiesCheck(Json root) {
         this.root = root;
      }

      /**
       * @return a description of each property that {@code unevaluatedProperties} rejects, empty if there is none
       */
      Set<String> check(Json document) {
         evaluate(root, document, "");
         return errors;
      }

      /**
       * Walks {@code value} with {@code schema}, recording errors, and returns the names of the properties of
       * {@code value} that {@code schema} evaluated (empty when {@code value} is not an object).
       */
      private Set<String> evaluate(Json schema, Json value, String path) {
         Set<String> evaluated = new HashSet<>();
         if (schema == null || !schema.isObject() || value == null) {
            return evaluated;
         }
         Visit visit = new Visit(schema, value);
         if (!visiting.add(visit)) {
            return evaluated;
         }
         try {
            if (schema.has("$ref") && schema.at("$ref").isString()) {
               evaluated.addAll(evaluate(resolveRef(schema.at("$ref").asString()), value, path));
            }
            if (schema.has("allOf")) {
               for (Json sub : schema.at("allOf").asJsonList()) {
                  evaluated.addAll(evaluate(sub, value, path));
               }
            }
            for (String keyword : new String[]{"anyOf", "oneOf"}) {
               if (schema.has(keyword)) {
                  for (Json sub : schema.at(keyword).asJsonList()) {
                     if (isValid(sub, value)) {
                        evaluated.addAll(evaluate(sub, value, path));
                     }
                  }
               }
            }
            if (schema.has("if")) {
               Json condition = schema.at("if");
               if (isValid(condition, value)) {
                  evaluated.addAll(evaluate(condition, value, path));
                  evaluated.addAll(evaluate(schema.at("then"), value, path));
               } else {
                  evaluated.addAll(evaluate(schema.at("else"), value, path));
               }
            }
            if (value.isArray()) {
               Json items = schema.at("items");
               if (items != null && items.isObject()) {
                  List<Json> elements = value.asJsonList();
                  for (int i = 0; i < elements.size(); i++) {
                     evaluate(items, elements.get(i), path + "/" + i);
                  }
               }
            }
            if (!value.isObject()) {
               return evaluated;
            }
            Map<String, Json> properties = value.asJsonMap();
            if (schema.has("dependentSchemas") && schema.at("dependentSchemas").isObject()) {
               for (Map.Entry<String, Json> e : schema.at("dependentSchemas").asJsonMap().entrySet()) {
                  if (properties.containsKey(e.getKey())) {
                     evaluated.addAll(evaluate(e.getValue(), value, path));
                  }
               }
            }
            Set<String> local = new HashSet<>();
            Json declared = schema.at("properties");
            if (declared != null && declared.isObject()) {
               for (Map.Entry<String, Json> e : declared.asJsonMap().entrySet()) {
                  if (properties.containsKey(e.getKey())) {
                     local.add(e.getKey());
                     evaluate(e.getValue(), properties.get(e.getKey()), path + "/" + e.getKey());
                  }
               }
            }
            Json patternProperties = schema.at("patternProperties");
            if (patternProperties != null && patternProperties.isObject()) {
               for (Map.Entry<String, Json> e : patternProperties.asJsonMap().entrySet()) {
                  Pattern pattern = patterns.computeIfAbsent(e.getKey(), Pattern::compile);
                  for (Map.Entry<String, Json> p : properties.entrySet()) {
                     if (pattern.matcher(p.getKey()).find()) {
                        local.add(p.getKey());
                        evaluate(e.getValue(), p.getValue(), path + "/" + p.getKey());
                     }
                  }
               }
            }
            Json additional = schema.at("additionalProperties");
            if (additional != null) {
               // additionalProperties: false is enforced by mjson, so here it only marks the others as evaluated
               for (Map.Entry<String, Json> p : properties.entrySet()) {
                  if (!local.contains(p.getKey())) {
                     local.add(p.getKey());
                     evaluate(additional, p.getValue(), path + "/" + p.getKey());
                  }
               }
            }
            evaluated.addAll(local);
            Json unevaluated = schema.at("unevaluatedProperties");
            if (unevaluated != null) {
               for (Map.Entry<String, Json> p : properties.entrySet()) {
                  if (evaluated.contains(p.getKey())) {
                     continue;
                  }
                  if (unevaluated.isBoolean() && !unevaluated.asBoolean()) {
                     errors.add("Property '" + p.getKey() + "' at '" + (path.isEmpty() ? "/" : path)
                           + "' is not allowed: it is not declared by the schema, which sets unevaluatedProperties to false");
                  } else {
                     evaluate(unevaluated, p.getValue(), path + "/" + p.getKey());
                  }
               }
               evaluated.addAll(properties.keySet());
            }
            return evaluated;
         } finally {
            visiting.remove(visit);
         }
      }

      private Json resolveRef(String ref) {
         if (!ref.startsWith("#")) {
            // External references were inlined when the schema was loaded; anything left can't be followed
            return null;
         }
         // A local $ref inside content inlined from another file (for example the JGroups schema) points into that
         // file, not into the root schema. Such a reference can't be followed here, so it evaluates no properties.
         // None of the inlined schemas use unevaluatedProperties, so this doesn't hide any error.
         Json target = root;
         for (String part : ref.substring(1).split("/")) {
            if (part.isEmpty()) continue;
            part = part.replace("~1", "/").replace("~0", "~");
            if (target.isObject() && target.has(part)) {
               target = target.at(part);
            } else if (target.isArray() && part.chars().allMatch(Character::isDigit)
                  && Integer.parseInt(part) < target.asJsonList().size()) {
               target = target.at(Integer.parseInt(part));
            } else {
               return null;
            }
         }
         return target;
      }

      private boolean isValid(Json schema, Json value) {
         if (schema == null) {
            return true;
         }
         if (schema.isBoolean()) {
            return schema.asBoolean();
         }
         Json.Schema compiled = branchSchemas.computeIfAbsent(schema, s -> {
            // Give the branch access to the root definitions so that its local $refs resolve
            Json standalone = s.dup();
            if (!standalone.has("$defs") && root.has("$defs")) {
               standalone.set("$defs", root.at("$defs").dup());
            }
            return Json.schema(standalone);
         });
         Json result = compiled.validate(value);
         return result.at("ok") != null && result.at("ok").asBoolean();
      }
   }

   /**
    * Convenience to pick the right core schema for the current version.
    */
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
