package org.infinispan.cli.commands;

import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.EnumSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

import org.aesh.command.Command;
import org.aesh.command.CommandDefinition;
import org.aesh.command.CommandException;
import org.aesh.command.CommandResult;
import org.aesh.command.impl.completer.FileOptionCompleter;
import org.aesh.command.option.Argument;
import org.aesh.command.option.Option;
import org.infinispan.cli.Context;
import org.infinispan.cli.completers.BookmarkCompleter;
import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.impl.ContextAwareCommandInvocation;
import org.infinispan.cli.logging.Messages;
import org.infinispan.commons.util.Sensitive;
import org.infinispan.commons.util.UriUtils;
import org.kohsuke.MetaInfServices;
import org.wildfly.security.credential.PasswordCredential;
import org.wildfly.security.credential.store.CredentialStoreException;
import org.wildfly.security.credential.store.impl.KeyStoreCredentialStore;
import org.wildfly.security.password.interfaces.ClearPassword;

/**
 * @since 16.2
 */
@MetaInfServices(Command.class)
@CommandDefinition(name = "bookmark", description = "Manage connection bookmarks",
      groupCommands = {Bookmark.SetBookmark.class, Bookmark.Remove.class, Bookmark.Ls.class, Bookmark.Get.class})
public class Bookmark extends CliCommand {

   public static final String BOOKMARKS_FILE = "bookmarks.properties";
   static final String CREDENTIAL_STORE_FILE = "bookmarks.pfx";
   private static final Set<String> SECRET_KEYS = Set.of("password", "truststore-password", "keystore-password");

   /**
    * The name of the internal bookmark which resolves to the default server.
    */
   public static final String INTERNAL_BOOKMARK = "-";
   private static final String INTERNAL_BOOKMARK_URL = "http://localhost:11222";
   private static final ResolvedBookmark INTERNAL_BOOKMARK_VALUE = new ResolvedBookmark(
         INTERNAL_BOOKMARK_URL, null, null, null, null, null, null, false, null);

   @Override
   public CommandResult exec(ContextAwareCommandInvocation invocation) {
      invocation.println(invocation.getHelpInfo());
      return CommandResult.FAILURE;
   }

   @CommandDefinition(name = "set", description = "Creates or updates a bookmark")
   public static class SetBookmark extends CliCommand {

      @Argument(description = "The bookmark name", required = true, completer = BookmarkCompleter.class)
      String name;

      @Option(shortName = 'u', description = "The connection URL (e.g. hotrod://host:11222, http://host:11222). If omitted and the CLI is connected, the current connection URL is used.")
      String url;

      @Option(description = "The username for authentication. If unspecified, the ISPN_USERNAME environment variable will be used.", defaultValue = "${env:ISPN_USERNAME}")
      String username;

      @Option(description = "The password for authentication. If unspecified, the ISPN_PASSWORD environment variable will be used.", defaultValue = "${env:ISPN_PASSWORD}")
      String password;

      @Option(description = "The path to a truststore file", completer = FileOptionCompleter.class)
      String truststore;

      @Option(name = "truststore-password", description = "The password for the truststore")
      String truststorePassword;

      @Option(description = "The path to a keystore file", completer = FileOptionCompleter.class)
      String keystore;

      @Option(name = "keystore-password", description = "The password for the keystore")
      String keystorePassword;

      @Option(hasValue = false, description = "Whether to trust all server certificates", name = "trustall")
      boolean trustAll;

      @Option(hasValue = false, description = "Removes any passwords previously stored for the bookmark", name = "clear-secrets")
      boolean clearSecrets;

      @Option(name = "hostname-verifier", description = "A regular expression used to match hostnames when connecting to SSL/TLS-enabled servers")
      String hostnameVerifier;

      @Override
      public CommandResult exec(ContextAwareCommandInvocation invocation) throws CommandException {
         if (INTERNAL_BOOKMARK.equals(name)) {
            throw Messages.MSG.internalBookmark(name);
         }
         Context context = invocation.getContext();
         // Aesh sets unspecified options to empty string, normalize to null
         url = emptyToNull(url);
         username = emptyToNull(username);
         password = emptyToNull(password);
         truststore = emptyToNull(truststore);
         truststorePassword = emptyToNull(truststorePassword);
         keystore = emptyToNull(keystore);
         keystorePassword = emptyToNull(keystorePassword);
         hostnameVerifier = emptyToNull(hostnameVerifier);

         // Infer values from the current connection if not explicitly provided
         Connection connection = invocation.getContext().connection();
         if (connection.isConnected()) {
            if (url == null) {
               url = connection.getURI();
            }
            if (username == null) {
               username = connection.getUsername();
            }
            if (truststore == null) {
               truststore = context.getProperty(Context.Property.TRUSTSTORE);
            }
            if (truststorePassword == null) {
               truststorePassword = context.getProperty(Context.Property.TRUSTSTORE_PASSWORD);
            }
            if (keystore == null) {
               keystore = context.getProperty(Context.Property.KEYSTORE);
            }
            if (keystorePassword == null) {
               keystorePassword = context.getProperty(Context.Property.KEYSTORE_PASSWORD);
            }
         }

         // For new bookmarks, a URL is required. For existing ones, keep the current URL.
         Properties existing = loadBookmarks(context);
         if (url == null) {
            url = existing.getProperty(name + ".url");
         }
         if (url == null) {
            throw Messages.MSG.bookmarkUrlRequired();
         }

         // Extract credentials from URL userInfo and store them separately
         URI parsedUri = URI.create(url);
         // Multi-server authorities are not recognized as server authorities by java.net.URI.
         String authority = parsedUri.getRawAuthority();
         int at = authority == null ? -1 : authority.lastIndexOf('@');
         String userInfo = at < 0 ? null : authority.substring(0, at);
         if (userInfo != null) {
            int colon = userInfo.indexOf(':');
            if (colon >= 0) {
               if (username == null) {
                  username = UriUtils.decode(userInfo.substring(0, colon));
               }
               if (password == null) {
                  password = UriUtils.decode(userInfo.substring(colon + 1));
               }
            } else {
               if (username == null) {
                  username = UriUtils.decode(userInfo);
               }
            }
            // Rebuild URL without credentials
            StringBuilder cleanUrl = new StringBuilder();
            cleanUrl.append(parsedUri.getScheme()).append("://");
            cleanUrl.append(authority.substring(at + 1));
            if (parsedUri.getRawPath() != null && !parsedUri.getRawPath().isEmpty()) {
               cleanUrl.append(parsedUri.getRawPath());
            }
            if (parsedUri.getRawQuery() != null) {
               cleanUrl.append('?').append(parsedUri.getRawQuery());
            }
            if (parsedUri.getRawFragment() != null) {
               cleanUrl.append('#').append(parsedUri.getRawFragment());
            }
            url = cleanUrl.toString();
         }

         Properties bookmarks = loadBookmarks(context);
         setIfPresent(bookmarks, name, "url", url);
         setIfPresent(bookmarks, name, "username", username);
         setIfPresent(bookmarks, name, "truststore", truststore);
         setIfPresent(bookmarks, name, "keystore", keystore);
         if (trustAll) {
            bookmarks.setProperty(name + ".trustall", "true");
         } else {
            // The flag cannot distinguish "not specified" from "false", so always reset it when updating
            bookmarks.remove(name + ".trustall");
         }
         setIfPresent(bookmarks, name, "hostname-verifier", hostnameVerifier);
         saveBookmarks(invocation, bookmarks);

         // Store secrets in the credential store
         boolean hasSecrets = password != null || truststorePassword != null || keystorePassword != null;
         if (clearSecrets) {
            try {
               removeSecrets(context, name);
            } catch (CredentialStoreException e) {
               throw Messages.MSG.failedToRemoveCredentials(e);
            }
         }
         if (hasSecrets) {
            try {
               KeyStoreCredentialStore store = openCredentialStoreWithFallback(context, true);
               storeSecret(store, name, "password", password);
               storeSecret(store, name, "truststore-password", truststorePassword);
               storeSecret(store, name, "keystore-password", keystorePassword);
               store.flush();
               restrictFilePermissions(invocation);
            } catch (CredentialStoreException e) {
               throw Messages.MSG.failedToStoreCredentials(e);
            }
         }

         invocation.println(Messages.MSG.bookmarkSaved(name));
         return CommandResult.SUCCESS;
      }

      private void setIfPresent(Properties props, String bookmark, String key, String value) {
         String propKey = bookmark + "." + key;
         if (value != null) {
            props.setProperty(propKey, value);
         }
      }
   }

   @CommandDefinition(name = "remove", description = "Removes a bookmark", aliases = "rm")
   public static class Remove extends CliCommand {

      @Argument(description = "The bookmark name to remove", required = true, completer = BookmarkCompleter.class)
      String name;

      @Override
      public CommandResult exec(ContextAwareCommandInvocation invocation) throws CommandException {
         if (INTERNAL_BOOKMARK.equals(name)) {
            throw Messages.MSG.internalBookmark(name);
         }
         Context context = invocation.getContext();
         Properties bookmarks = loadBookmarks(context);
         String prefix = name + ".";
         List<String> toRemove = bookmarks.stringPropertyNames().stream()
               .filter(k -> k.startsWith(prefix)).toList();
         boolean found = !toRemove.isEmpty();
         toRemove.forEach(bookmarks::remove);
         if (!found) {
            invocation.errorln(Messages.MSG.bookmarkNotFound(name));
            return CommandResult.FAILURE;
         }
         saveBookmarks(invocation, bookmarks);

         // Remove secrets from credential store if it exists
         try {
            removeSecrets(context, name);
         } catch (CredentialStoreException e) {
            invocation.errorln(Messages.MSG.cannotRemoveCredentials(e.getMessage()));
         }

         invocation.println(Messages.MSG.bookmarkRemoved(name));
         return CommandResult.SUCCESS;
      }
   }

   @CommandDefinition(name = "ls", description = "Lists all bookmarks")
   public static class Ls extends CliCommand {

      @Override
      public CommandResult exec(ContextAwareCommandInvocation invocation) throws CommandException {
         Context context = invocation.getContext();
         Properties bookmarks = loadBookmarks(context);
         Set<String> names = new TreeSet<>();
         for (String key : bookmarks.stringPropertyNames()) {
            int dot = key.indexOf('.');
            if (dot > 0) {
               names.add(key.substring(0, dot));
            }
         }
         if (names.isEmpty()) {
            invocation.println(Messages.MSG.noBookmarks());
         } else {
            for (String name : names) {
               String url = ResolvedBookmark.redactUrl(bookmarks.getProperty(name + ".url", ""));
               String username = bookmarks.getProperty(name + ".username");
               if (username != null) {
                  invocation.println(name + " = " + url + " (user: " + username + ")");
               } else {
                  invocation.println(name + " = " + url);
               }
            }
         }
         return CommandResult.SUCCESS;
      }
   }

   @CommandDefinition(name = "get", description = "Shows details for a bookmark")
   public static class Get extends CliCommand {

      @Argument(description = "The bookmark name", required = true, completer = BookmarkCompleter.class)
      String name;

      @Override
      public CommandResult exec(ContextAwareCommandInvocation invocation) throws CommandException {
         Context context = invocation.getContext();
         Properties bookmarks = loadBookmarks(context);
         String prefix = name + ".";
         boolean found = false;
         for (String key : new TreeSet<>(bookmarks.stringPropertyNames())) {
            if (key.startsWith(prefix)) {
               String prop = key.substring(prefix.length());
               String value = bookmarks.getProperty(key);
               invocation.println(prop + " = " + ("url".equals(prop) ? ResolvedBookmark.redactUrl(value) : value));
               found = true;
            }
         }

         // Show which secrets are stored (without revealing values)
         Path storePath = context.configPath().resolve(CREDENTIAL_STORE_FILE);
         if (Files.exists(storePath)) {
            try {
               KeyStoreCredentialStore store = openCredentialStoreWithFallback(context, false);
               for (String secretKey : SECRET_KEYS) {
                  if (store.exists(credentialAlias(name, secretKey), PasswordCredential.class)) {
                     invocation.println(secretKey + " = ********");
                     found = true;
                  }
               }
            } catch (CredentialStoreException e) {
               invocation.errorln(Messages.MSG.cannotReadCredentials(e.getMessage()));
            }
         }

         if (!found) {
            invocation.errorln(Messages.MSG.bookmarkNotFound(name));
            return CommandResult.FAILURE;
         }
         return CommandResult.SUCCESS;
      }
   }

   static Properties loadBookmarks(Context context) {
      Path configPath = context.configPath();
      Path bookmarksFile = configPath.resolve(BOOKMARKS_FILE);
      Properties props = new Properties();
      if (Files.exists(bookmarksFile)) {
         try (Reader r = Files.newBufferedReader(bookmarksFile)) {
            props.load(r);
         } catch (IOException e) {
            throw Messages.MSG.bookmarkLoadFailure(e);
         }
      }
      return props;
   }

   static void saveBookmarks(ContextAwareCommandInvocation invocation, Properties bookmarks) {
      Path configPath = invocation.getContext().configPath();
      Path bookmarksFile = configPath.resolve(BOOKMARKS_FILE);
      try {
         Files.createDirectories(configPath);
         try (Writer w = Files.newBufferedWriter(bookmarksFile)) {
            bookmarks.store(w, null);
         }
      } catch (IOException e) {
         throw Messages.MSG.bookmarkSaveFailure(e);
      }
   }

   static String credentialAlias(String bookmarkName, String secretKey) {
      return "bookmark." + bookmarkName + "." + secretKey;
   }

   static KeyStoreCredentialStore openCredentialStore(Context context, boolean create, char[] masterPassword)
         throws CredentialStoreException {
      Path storePath = context.configPath().resolve(CREDENTIAL_STORE_FILE);
      return Credentials.getKeyStoreCredentialStore(storePath, Credentials.STORE_TYPE, create, masterPassword);
   }

   /**
    * Attempts to open the credential store with an empty password first.
    * If that fails, prompts the user for the master password, asking the user
    * to create and confirm one if the credential store does not exist yet.
    */
   static KeyStoreCredentialStore openCredentialStoreWithFallback(Context context, boolean create)
         throws CredentialStoreException {
      try {
         return openCredentialStore(context, false, new char[0]);
      } catch (CredentialStoreException e) {
         Path storePath = context.configPath().resolve(CREDENTIAL_STORE_FILE);
         char[] masterPassword = create && !Files.exists(storePath)
               ? createMasterPassword(context)
               : getMasterPassword(context);
         return openCredentialStore(context, create, masterPassword);
      }
   }

   static void restrictFilePermissions(ContextAwareCommandInvocation invocation) {
      Path storePath = invocation.getContext().configPath().resolve(CREDENTIAL_STORE_FILE);
      try {
         Files.setPosixFilePermissions(storePath, EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
      } catch (UnsupportedOperationException e) {
         // Non-POSIX filesystem (e.g. Windows), skip
      } catch (IOException e) {
         invocation.errorln("Warning: could not restrict permissions on " + storePath + ": " + e.getMessage());
      }
   }

   static char[] getMasterPassword(Context context) {
      return readMasterPassword(context, Messages.MSG.bookmarkMasterPassword(), null);
   }

   static char[] createMasterPassword(Context context) {
      return readMasterPassword(context, Messages.MSG.bookmarkMasterPasswordCreate(),
            Messages.MSG.bookmarkMasterPasswordConfirm());
   }

   private static char[] readMasterPassword(Context context, String prompt, String confirmPrompt) {
      try {
         return context.readPassword(prompt, confirmPrompt).toCharArray();
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
         throw new IllegalStateException("Interrupted while reading master password", e);
      }
   }

   private static String emptyToNull(String value) {
      return value == null || value.isEmpty() ? null : value;
   }

   private static void storeSecret(KeyStoreCredentialStore store, String bookmarkName, String secretKey, String value)
         throws CredentialStoreException {
      if (value != null) {
         String alias = credentialAlias(bookmarkName, secretKey);
         store.store(alias, new PasswordCredential(ClearPassword.createRaw(ClearPassword.ALGORITHM_CLEAR, value.toCharArray())), null);
      }
   }

   private static void removeSecrets(Context context, String bookmarkName) throws CredentialStoreException {
      Path storePath = context.configPath().resolve(CREDENTIAL_STORE_FILE);
      if (!Files.exists(storePath)) {
         return;
      }
      KeyStoreCredentialStore store = openCredentialStoreWithFallback(context, false);
      removeSecrets(store, bookmarkName);
      store.flush();
   }

   private static void removeSecrets(KeyStoreCredentialStore store, String bookmarkName) throws CredentialStoreException {
      for (String secretKey : SECRET_KEYS) {
         String alias = credentialAlias(bookmarkName, secretKey);
         if (store.exists(alias, PasswordCredential.class)) {
            store.remove(alias, PasswordCredential.class, null, null);
         }
      }
   }

   /**
    * Resolved bookmark data including secrets.
    */
   public record ResolvedBookmark(String url, String username, String password,
                                  String truststore, String truststorePassword,
                                  String keystore, String keystorePassword,
                                  boolean trustAll, String hostnameVerifier) {

      @Override
      public String toString() {
         return "ResolvedBookmark[" +
               "url=" + redactUrl(url) +
               ", username=" + redact(username) +
               ", password=" + redact(password) +
               ", truststore=" + truststore +
               ", truststorePassword=" + redact(truststorePassword) +
               ", keystore=" + keystore +
               ", keystorePassword=" + redact(keystorePassword) +
               ", trustAll=" + trustAll +
               ", hostnameVerifier=" + hostnameVerifier +
               ']';
      }

      private static String redact(String value) {
         return value == null ? "null" : "***";
      }

      /**
       * Redacts any userinfo (e.g. user:password@) embedded in the URL and the values of credential-like query
       * parameters (e.g. ?infinispan.rest.auth_password=...).
       */
      private static String redactUrl(String url) {
         if (url == null) {
            return "null";
         }
         int queryStart = url.indexOf('?');
         String prefix = queryStart < 0 ? url : url.substring(0, queryStart);
         String query = queryStart < 0 ? null : url.substring(queryStart + 1);
         int schemeEnd = prefix.indexOf("://");
         int start = schemeEnd < 0 ? 0 : schemeEnd + 3;
         int at = prefix.lastIndexOf('@');
         if (at < start) at = -1;
         StringBuilder sb = new StringBuilder(at < 0 ? prefix : prefix.substring(0, schemeEnd < 0 ? 0 : schemeEnd + 3) + "***" + prefix.substring(at));
         if (query != null) {
            sb.append('?');
            String[] parts = query.split("&");
            for (int i = 0; i < parts.length; i++) {
               if (i > 0) {
                  sb.append('&');
               }
               String part = parts[i];
               int eq = part.indexOf('=');
               if (eq > 0 && Sensitive.isSensitiveKey(UriUtils.decode(part.substring(0, eq)))) {
                  sb.append(part, 0, eq + 1).append("***");
               } else {
                  sb.append(part);
               }
            }
         }
         return sb.toString();
      }
   }

   /**
    * Resolves a bookmark by name, loading properties and secrets.
    * Returns null if the bookmark does not exist.
    */
   public static ResolvedBookmark resolve(Context context, String bookmarkName) {
      if (INTERNAL_BOOKMARK.equals(bookmarkName)) {
         return INTERNAL_BOOKMARK_VALUE;
      }
      Properties bookmarks = loadBookmarks(context);
      String url = bookmarks.getProperty(bookmarkName + ".url");
      if (url == null) {
         return null;
      }
      String username = bookmarks.getProperty(bookmarkName + ".username");
      String truststore = bookmarks.getProperty(bookmarkName + ".truststore");
      String keystore = bookmarks.getProperty(bookmarkName + ".keystore");
      boolean trustAll = Boolean.parseBoolean(bookmarks.getProperty(bookmarkName + ".trustall"));
      String hostnameVerifier = bookmarks.getProperty(bookmarkName + ".hostname-verifier");

      String password = null;
      String truststorePassword = null;
      String keystorePassword = null;
      Path storePath = context.configPath().resolve(CREDENTIAL_STORE_FILE);
      if (Files.exists(storePath)) {
         try {
            KeyStoreCredentialStore store = openCredentialStoreWithFallback(context, false);
            password = retrieveSecret(store, bookmarkName, "password");
            truststorePassword = retrieveSecret(store, bookmarkName, "truststore-password");
            keystorePassword = retrieveSecret(store, bookmarkName, "keystore-password");
         } catch (CredentialStoreException e) {
            throw Messages.MSG.cannotReadCredentials(e);
         }
      }

      return new ResolvedBookmark(url, username, password, truststore, truststorePassword, keystore, keystorePassword, trustAll, hostnameVerifier);
   }

   private static String retrieveSecret(KeyStoreCredentialStore store, String bookmarkName, String secretKey)
         throws CredentialStoreException {
      String alias = credentialAlias(bookmarkName, secretKey);
      PasswordCredential credential = store.retrieve(alias, PasswordCredential.class, null, null, null);
      if (credential != null) {
         return new String(credential.getPassword().castAndApply(ClearPassword.class, ClearPassword::getPassword));
      }
      return null;
   }

   /**
    * Resolves a bookmark without interactive prompts. Tries empty master password first,
    * then the {@code ISPN_BOOKMARK_PASSWORD} environment variable. Returns null if the
    * bookmark does not exist. Throws if the credential store requires a master password
    * that is not available.
    */
   public static ResolvedBookmark resolveNonInteractive(Path configPath, String bookmarkName) throws CredentialStoreException, IOException {
      if (INTERNAL_BOOKMARK.equals(bookmarkName)) {
         return INTERNAL_BOOKMARK_VALUE;
      }
      Path bookmarksFile = configPath.resolve(BOOKMARKS_FILE);
      Properties bookmarks = new Properties();
      if (Files.exists(bookmarksFile)) {
         try (Reader r = Files.newBufferedReader(bookmarksFile)) {
            bookmarks.load(r);
         }
      }
      String url = bookmarks.getProperty(bookmarkName + ".url");
      if (url == null) {
         return null;
      }
      String username = bookmarks.getProperty(bookmarkName + ".username");
      String truststore = bookmarks.getProperty(bookmarkName + ".truststore");
      String keystore = bookmarks.getProperty(bookmarkName + ".keystore");
      boolean trustAll = Boolean.parseBoolean(bookmarks.getProperty(bookmarkName + ".trustall"));
      String hostnameVerifier = bookmarks.getProperty(bookmarkName + ".hostname-verifier");

      String password = null;
      String truststorePassword = null;
      String keystorePassword = null;
      Path storePath = configPath.resolve(CREDENTIAL_STORE_FILE);
      if (Files.exists(storePath)) {
         KeyStoreCredentialStore store;
         try {
            store = Credentials.getKeyStoreCredentialStore(storePath, Credentials.STORE_TYPE, false, new char[0]);
         } catch (CredentialStoreException e) {
            String envPassword = System.getenv("ISPN_BOOKMARK_PASSWORD");
            if (envPassword != null) {
               store = Credentials.getKeyStoreCredentialStore(storePath, Credentials.STORE_TYPE, false, envPassword.toCharArray());
            } else {
               throw e;
            }
         }
         password = retrieveSecret(store, bookmarkName, "password");
         truststorePassword = retrieveSecret(store, bookmarkName, "truststore-password");
         keystorePassword = retrieveSecret(store, bookmarkName, "keystore-password");
      }

      return new ResolvedBookmark(url, username, password, truststore, truststorePassword, keystore, keystorePassword, trustAll, hostnameVerifier);
   }
}
