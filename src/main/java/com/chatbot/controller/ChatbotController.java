package com.chatbot.controller;

import org.springframework.ai.chat.memory.ChatMemory;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.messages.Message;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import java.awt.*;
import java.time.Duration;
import java.util.List;

@RestController
public class ChatbotController {

    ChatModel chatModel;
    ChatMemory chatMemory;

    public ChatbotController(ChatModel chatModel, ChatMemory chatMemory) {
        this.chatModel = chatModel;
        this.chatMemory = chatMemory;
    }

    @GetMapping("/user")
    @CrossOrigin(origins = "http://localhost:5173/")
    public String getAnswer(@RequestParam String query, @RequestParam String userId) {
        System.out.println("Query: " + query);
        System.out.println("User: " + userId);
        // Add user message to memory
        UserMessage userMessage = new UserMessage(query);
        chatMemory.add(userId, userMessage);
        // Retrieve full conversation history for this user
        List<Message> history = chatMemory.get(userId);
        // Build prompt with history
        Prompt prompt = new Prompt(history);
        // Call model with full history
        ChatResponse chatResponse = chatModel.call(prompt);
        // Save model response to memory
        chatMemory.add(userId, chatResponse.getResult().getOutput());
        return chatResponse.getResult().getOutput().getText();

    }

    @GetMapping(value = "/stream-user", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @CrossOrigin(origins = "http://localhost:5173/")
    public Flux<String> getStreamAnswer(@RequestParam String query, @RequestParam String userId) {
        System.out.println("Query: " + query);
        System.out.println("User: " + userId);
        // Add user message to memory
        UserMessage userMessage = new UserMessage(query);
        chatMemory.add(userId, userMessage);
        // Retrieve full conversation history for this user
        List<Message> history = chatMemory.get(userId);
        // Build prompt with history
        Prompt prompt = new Prompt(history);
        // Stream model response
        return chatModel.stream(prompt)
                .map(chatResponse -> chatResponse.getResult().getOutput().getText())
                .map(text -> text.replaceAll("\\*\\*\\s*([\\s\\S]*?)\\s*\\*\\*", "**$1**"))
                .flatMap(paragraphText -> Flux.fromArray(paragraphText.split("\\n\\n")))
                .concatMap(paragraph -> {
                    String[] words = paragraph.split(" ");
                    return Flux.fromArray(words)
                            .map(word -> word + " ")
                            .delayElements(Duration.ofMillis(100))
                            .concatWith(Flux.just("\n"));
                })
                // Collect the full response once streaming completes, then save to memory
                .collectList()
                .flatMapMany(chunks -> {
                    String fullResponse = String.join("", chunks);
                    chatMemory.add(userId, new AssistantMessage(fullResponse));
                    return Flux.fromIterable(chunks);
                });


    }
}
