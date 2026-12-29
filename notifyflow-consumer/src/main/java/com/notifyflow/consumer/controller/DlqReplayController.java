package com.notifyflow.consumer.controller;

import com.notifyflow.consumer.dto.ReplayRequest;
import com.notifyflow.consumer.dto.ReplayResponse;
import com.notifyflow.consumer.service.DlqReplayService;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/admin/dlq")
public class DlqReplayController {

    private final DlqReplayService replayService;

    public DlqReplayController(DlqReplayService replayService) {
        this.replayService = replayService;
    }

    @PostMapping("/replay")
    public ResponseEntity<ReplayResponse> replay(
            @RequestBody ReplayRequest request) {

        System.out.println(">>> DLQ REPLAY CONTROLLER HIT");
        System.out.println(">>> Source Queue: " + request.sourceQueue());

        ReplayResponse response =
                replayService.replay(request.sourceQueue());

        return ResponseEntity.ok(response);
    }
}