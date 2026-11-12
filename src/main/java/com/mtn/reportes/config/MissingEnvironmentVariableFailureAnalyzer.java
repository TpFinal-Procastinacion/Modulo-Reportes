package com.mtn.reportes.config;

import org.springframework.boot.diagnostics.AbstractFailureAnalyzer;
import org.springframework.boot.diagnostics.FailureAnalysis;

public class MissingEnvironmentVariableFailureAnalyzer
        extends AbstractFailureAnalyzer<MissingEnvironmentVariableException> {

    @Override
    protected FailureAnalysis analyze(Throwable rootFailure, MissingEnvironmentVariableException cause) {
        return new FailureAnalysis(
                cause.getMessage(),
                "Configura esa variable de entorno (ver .env.example) y volve a iniciar la aplicacion.",
                cause);
    }
}
