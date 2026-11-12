package com.mtn.reportes.config;

public class MissingEnvironmentVariableException extends RuntimeException {

    public MissingEnvironmentVariableException(String environmentVariableName) {
        super("Falta la variable de entorno " + environmentVariableName);
    }
}
