package org.fdj.api.dto;

public record UserStatistics(String userId, long totalParticipations, long winningParticipations, double winningRate) {}
