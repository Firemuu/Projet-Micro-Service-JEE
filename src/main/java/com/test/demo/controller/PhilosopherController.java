package com.test.demo.controller;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

import com.test.demo.distributed.TraceService;

@Controller
public class PhilosopherController {
    private final TraceService trace;

    public PhilosopherController(TraceService trace) {
        this.trace = trace;
    }

    @GetMapping("/dashboard")
    public String dashboard(Model model) {
        model.addAttribute("events", trace.snapshot());
        return "index";
    }
}
