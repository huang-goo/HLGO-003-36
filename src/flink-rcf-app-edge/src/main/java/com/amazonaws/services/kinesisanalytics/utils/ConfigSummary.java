/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.utils;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

public class ConfigSummary {

    private static final Logger LOG = LoggerFactory.getLogger(ConfigSummary.class);
    private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

    private static final Set<String> SENSITIVE_KEYWORDS = new HashSet<>(Arrays.asList(
            "password", "passwd", "secret", "token", "credential", "auth", "seed", "private"
    ));

    private static final String MASK = "******";

    private final String environment;
    private final ParameterTool params;
    private final List<ParamSpec> specs;
    private final Set<String> knownKeys;
    private final List<String> globalWarnings;

    private ConfigSummary(String environment, ParameterTool params, List<ParamSpec> specs) {
        this.environment = environment;
        this.params = params;
        this.specs = specs;
        this.knownKeys = new LinkedHashSet<>();
        for (ParamSpec spec : specs) {
            knownKeys.add(spec.key);
        }
        this.globalWarnings = new ArrayList<>();
    }

    public static class ParamSpec {
        private final String key;
        private final String defaultValue;
        private final boolean explicitSensitive;
        private final Predicate<String> validator;
        private final String validationMsg;

        private ParamSpec(Builder builder) {
            this.key = builder.key;
            this.defaultValue = builder.defaultValue;
            this.explicitSensitive = builder.explicitSensitive;
            this.validator = builder.validator;
            this.validationMsg = builder.validationMsg;
        }

        public static Builder builder(String key) {
            return new Builder(key);
        }

        public static class Builder {
            private final String key;
            private String defaultValue;
            private boolean explicitSensitive;
            private Predicate<String> validator;
            private String validationMsg;

            private Builder(String key) {
                this.key = key;
            }

            public Builder defaultValue(String defaultValue) {
                this.defaultValue = defaultValue;
                return this;
            }

            public Builder sensitive() {
                this.explicitSensitive = true;
                return this;
            }

            public Builder validate(Predicate<String> validator, String msg) {
                this.validator = validator;
                this.validationMsg = msg;
                return this;
            }

            public ParamSpec build() {
                return new ParamSpec(this);
            }
        }
    }

    public static Builder builder(String environment, ParameterTool params) {
        return new Builder(environment, params);
    }

    public static class Builder {
        private final String environment;
        private final ParameterTool params;
        private final List<ParamSpec> specs = new ArrayList<>();

        private Builder(String environment, ParameterTool params) {
            this.environment = environment;
            this.params = params;
        }

        public Builder addParam(ParamSpec spec) {
            specs.add(spec);
            return this;
        }

        public Builder addParam(String key) {
            specs.add(ParamSpec.builder(key).build());
            return this;
        }

        public Builder addParam(String key, String defaultValue) {
            specs.add(ParamSpec.builder(key).defaultValue(defaultValue).build());
            return this;
        }

        public ConfigSummary build() {
            return new ConfigSummary(environment, params, specs);
        }
    }

    private static boolean isSensitiveByKey(String key) {
        String lower = key.toLowerCase();
        for (String keyword : SENSITIVE_KEYWORDS) {
            if (lower.contains(keyword)) {
                return true;
            }
        }
        return false;
    }

    private static String maskValue(String value) {
        if (value == null) {
            return null;
        }
        if (value.length() <= 4) {
            return "****";
        }
        return value.substring(0, 2) + "****" + value.substring(value.length() - 2);
    }

    public static boolean isValidPositiveInt(String value) {
        try {
            return Integer.parseInt(value) > 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    public static boolean isValidPositiveLong(String value) {
        try {
            return Long.parseLong(value) > 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    public static boolean isValidPositiveDouble(String value) {
        try {
            return Double.parseDouble(value) > 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    public static boolean isValidBoolean(String value) {
        return "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value);
    }

    public static boolean isValidPort(String value) {
        try {
            int port = Integer.parseInt(value);
            return port > 0 && port <= 65535;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    public static boolean isNonBlank(String value) {
        return value != null && !value.trim().isEmpty();
    }

    public String toJson() {
        JsonObject root = new JsonObject();
        root.addProperty("type", "ConfigSummary");
        root.addProperty("timestamp", Instant.now().toString());
        root.addProperty("environment", environment);

        JsonArray parametersArray = new JsonArray();

        for (ParamSpec spec : specs) {
            JsonObject item = new JsonObject();
            String rawValue = params.get(spec.key);
            boolean isDefault = rawValue != null && spec.defaultValue != null && rawValue.equals(spec.defaultValue);
            boolean isMissing = rawValue == null && spec.defaultValue == null;
            boolean hasDefaultButMissing = rawValue == null && spec.defaultValue != null;
            boolean sensitive = spec.explicitSensitive || isSensitiveByKey(spec.key);

            item.addProperty("key", spec.key);

            if (sensitive && rawValue != null) {
                item.addProperty("value", maskValue(rawValue));
                item.addProperty("is_masked", true);
            } else if (rawValue != null) {
                item.addProperty("value", rawValue);
                item.addProperty("is_masked", false);
            } else {
                item.addProperty("value", hasDefaultButMissing ? spec.defaultValue : "null");
                item.addProperty("is_masked", false);
            }

            item.addProperty("is_default", isDefault || hasDefaultButMissing);

            if (spec.defaultValue != null) {
                item.addProperty("default_value", spec.defaultValue);
            }

            if (isMissing) {
                item.addProperty("is_missing", true);
                globalWarnings.add("Required parameter '" + spec.key + "' is not set and has no default value");
            }

            if (sensitive) {
                item.addProperty("is_sensitive", true);
            }

            if (rawValue != null && spec.validator != null && !spec.validator.test(rawValue)) {
                String warning = spec.validationMsg != null
                        ? spec.validationMsg
                        : "Invalid value for parameter '" + spec.key + "': '" + rawValue + "'";
                item.addProperty("warning", warning);
                globalWarnings.add(warning);
            }

            parametersArray.add(item);
        }

        Map<String, String> allParams = new LinkedHashMap<>();
        params.toMap().forEach(allParams::put);

        JsonArray unknownArray = new JsonArray();
        for (Map.Entry<String, String> entry : allParams.entrySet()) {
            if (!knownKeys.contains(entry.getKey())) {
                JsonObject unknown = new JsonObject();
                unknown.addProperty("key", entry.getKey());
                boolean sensitive = isSensitiveByKey(entry.getKey());
                unknown.addProperty("value", sensitive ? maskValue(entry.getValue()) : entry.getValue());
                unknown.addProperty("is_masked", sensitive);
                unknown.addProperty("is_unknown", true);
                unknownArray.add(unknown);
                globalWarnings.add("Unknown parameter '" + entry.getKey() + "' detected");
            }
        }

        root.add("parameters", parametersArray);

        if (unknownArray.size() > 0) {
            root.add("unknown_parameters", unknownArray);
        }

        if (!globalWarnings.isEmpty()) {
            JsonArray warningsArray = new JsonArray();
            for (String w : globalWarnings) {
                warningsArray.add(w);
            }
            root.add("warnings", warningsArray);
        }

        return GSON.toJson(root);
    }

    public void log() {
        String json = toJson();
        LOG.info("SafeObservableConfigSummary: {}", json);

        if (!globalWarnings.isEmpty()) {
            for (String w : globalWarnings) {
                LOG.warn("ConfigWarning: {}", w);
            }
        }
    }
}
