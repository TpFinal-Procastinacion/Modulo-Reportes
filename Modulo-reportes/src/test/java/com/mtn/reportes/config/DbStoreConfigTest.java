package com.mtn.reportes.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DbStoreConfigTest {

    private final DbStoreConfig config = new DbStoreConfig();

    @Test
    void missingDbUrlFailsWithTheVariableName() {
        assertThatThrownBy(() -> config.dataSource("", "user", "pass"))
                .isInstanceOf(MissingEnvironmentVariableException.class)
                .hasMessageContaining("REPORTES_DB_URL");
    }

    @Test
    void missingDbPasswordFailsWithTheVariableName() {
        assertThatThrownBy(() -> config.dataSource("jdbc:postgresql://localhost:5432/reportes", "user", ""))
                .isInstanceOf(MissingEnvironmentVariableException.class)
                .hasMessageContaining("REPORTES_DB_PASS");
    }
}
