package com.mtn.reportes.config;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.firestore.Firestore;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.cloud.FirestoreClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Base64;

/**
 * Conexión a Firestore. Solo se activa con REPORTES_STORE=firestore.
 *
 * Usa las mismas variables que el Módulo de eventos (FIREBASE_PROJECT_ID y
 * FIREBASE_SERVICE_ACCOUNT_JSON en base64), así los dos apuntan al mismo proyecto de Firebase.
 */
@Configuration
@ConditionalOnProperty(name = "reportes.store", havingValue = "firestore")
public class FirestoreStoreConfig {

    @Bean
    public FirebaseApp firebaseApp(@Value("${reportes.firebase.project-id:}") String projectId,
                                   @Value("${reportes.firebase.service-account-json:}") String serviceAccountJsonBase64)
            throws IOException {
        requireNonBlank(projectId, "FIREBASE_PROJECT_ID");
        requireNonBlank(serviceAccountJsonBase64, "FIREBASE_SERVICE_ACCOUNT_JSON");

        if (!FirebaseApp.getApps().isEmpty()) {
            return FirebaseApp.getInstance();
        }

        byte[] decoded = Base64.getDecoder().decode(serviceAccountJsonBase64.trim());
        try (InputStream credentialsStream = new ByteArrayInputStream(decoded)) {
            FirebaseOptions options = FirebaseOptions.builder()
                    .setCredentials(GoogleCredentials.fromStream(credentialsStream))
                    .setProjectId(projectId)
                    .build();
            return FirebaseApp.initializeApp(options);
        }
    }

    @Bean
    public Firestore firestore(FirebaseApp firebaseApp) {
        return FirestoreClient.getFirestore(firebaseApp);
    }

    static void requireNonBlank(String value, String environmentVariableName) {
        if (value == null || value.isBlank()) {
            throw new MissingEnvironmentVariableException(environmentVariableName);
        }
    }
}
