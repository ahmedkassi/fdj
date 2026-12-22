package org.fdj.api;

import io.smallrye.common.annotation.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import org.fdj.api.dto.DrawStatistics;
import org.fdj.api.dto.DrawWinners;
import org.fdj.api.dto.UserParticipations;
import org.fdj.api.dto.UserStatistics;
import org.fdj.api.service.ParticipationService;

@Path("/")
@Produces(MediaType.APPLICATION_JSON)
@Blocking
@ApplicationScoped
public class ParticipationController {
    @Inject
    protected ParticipationService participationService;

    @GET
    @Path("users/{userId}/participations")
    public UserParticipations userParticipations(@PathParam("userId") String userId) {
        return participationService.userParticipations(userId);
    }

    @GET
    @Path("users/{userId}/statistics")
    public UserStatistics userStatistics(@PathParam("userId") String userId) {
        return participationService.userStatistics(userId);
    }

    @GET
    @Path("draws/{drawId}/statistics")
    public DrawStatistics drawStatistics(@PathParam("drawId") String drawId) {
        return participationService.drawStatistics(drawId);
    }

    @GET
    @Path("draws/{drawId}/winners")
    public DrawWinners winners(@PathParam("drawId") String drawId) {
        return participationService.winners(drawId);
    }

}
