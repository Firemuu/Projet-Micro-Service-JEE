package com.test.demo.web;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

import com.test.demo.distributed.TraceService;

@Controller
public class Controleur {
    private final TraceService trace;

    public Controleur(TraceService trace) {
        this.trace = trace;
    }

    @GetMapping("/")
    public String index(Model model) {
        model.addAttribute("events", trace.snapshot());
        return "index";
    }
}