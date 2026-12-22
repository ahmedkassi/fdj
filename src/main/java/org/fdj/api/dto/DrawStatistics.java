package org.fdj.api.dto;

public record DrawStatistics(String drawId, long totalParticipations, long winningParticipations, double winningRate) {}
