package com.sentinelpay.common.events;

public enum RiskRuleType {
    VELOCITY_SPIKE("High transaction frequency in 60s sliding window", 70),
    IMPOSSIBLE_TRAVEL("Geolocation jump exceeds 900 km/h", 90),
    BEHAVIORAL_AMOUNT_SPIKE("Transaction amount exceeds 4x rolling card average", 65);

    private final String description;
    private final int baseRiskScore;

    RiskRuleType(String description, int baseRiskScore) {
        this.description = description;
        this.baseRiskScore = baseRiskScore;
    }

    public String getDescription() {
        return description;
    }

    public int getBaseRiskScore() {
        return baseRiskScore;
    }
}