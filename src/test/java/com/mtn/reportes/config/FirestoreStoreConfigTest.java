package com.mtn.reportes.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FirestoreStoreConfigTest {

    private final FirestoreStoreConfig config = new FirestoreStoreConfig();

    @Test
    void missingProjectIdFailsWithTheVariableName() {
        assertThatThrownBy(() -> config.firebaseApp("", "e30="))
                .isInstanceOf(MissingEnvironmentVariableException.class)
                .hasMessageContaining("FIREBASE_PROJECT_ID");
    }

    @Test
    void missingServiceAccountFailsWithTheVariableName() {
        assertThatThrownBy(() -> config.firebaseApp("tpfinal-demo", " "))
                .isInstanceOf(MissingEnvironmentVariableException.class)
                .hasMessageContaining("FIREBASE_SERVICE_ACCOUNT_JSON");
    }
}
