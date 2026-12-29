//
//package com.notifyflow.consumer.replay;
//
//import org.springframework.http.ResponseEntity;
//import org.springframework.web.bind.annotation.*;
//
//@RestController
//@RequestMapping("/api/admin/dlq")
//public class DlqReplayController {
//
//    private final DlqReplayService replayService;
//
//    public DlqReplayController(DlqReplayService replayService) {
//        this.replayService = replayService;
//    }
//
//    @PostMapping("/replay")
//    public ResponseEntity<ReplayResponse> replay(
//            @RequestBody ReplayRequest request
//    ) {
//        ReplayResponse response =
//                replayService.replay(request.sourceQueue());
//
//        return ResponseEntity.ok(response);
//    }
//}
