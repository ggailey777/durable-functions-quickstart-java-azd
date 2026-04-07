package com.function;

import com.microsoft.azure.functions.annotation.*;
import com.microsoft.azure.functions.*;

import com.microsoft.durabletask.*;
import com.microsoft.durabletask.azurefunctions.DurableActivityTrigger;
import com.microsoft.durabletask.azurefunctions.DurableClientContext;
import com.microsoft.durabletask.azurefunctions.DurableClientInput;
import com.microsoft.durabletask.azurefunctions.DurableOrchestrationTrigger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class FetchOrchestration {

    private static final HttpClient httpClient = HttpClient.newBuilder()
        .followRedirects(HttpClient.Redirect.NORMAL)
        .build();

    /**
     * Orchestrator function: fans out to fetch titles from multiple URLs in parallel,
     * then fans in to aggregate the results.
     */
    @FunctionName("FetchOrchestration")
    public String runOrchestrator(
            @DurableOrchestrationTrigger(name = "taskOrchestrationContext") TaskOrchestrationContext ctx) {

        List<String> urls = List.of(
            "https://learn.microsoft.com/azure/azure-functions/durable/durable-functions-overview",
            "https://learn.microsoft.com/azure/azure-functions/durable/durable-task-scheduler/durable-task-scheduler",
            "https://learn.microsoft.com/azure/azure-functions/functions-scenarios",
            "https://learn.microsoft.com/azure/azure-functions/functions-create-ai-enabled-apps"
        );

        // Fan out: run fetching tasks in parallel
        List<Task<String>> parallelTasks = urls.stream()
            .map(url -> ctx.callActivity("FetchTitle", url, String.class))
            .collect(Collectors.toList());

        // Fan in: wait for all parallel tasks to complete
        List<String> results = ctx.allOf(parallelTasks).await();

        // Return fetched titles as a formatted string
        return String.join("; ", results);
    }

    /**
     * Activity function: fetches a URL and extracts the page title.
     */
    @FunctionName("FetchTitle")
    public String fetchTitle(
            @DurableActivityTrigger(name = "url") String url,
            final ExecutionContext context) {

        context.getLogger().info("Fetching from url " + url);

        // Strip surrounding quotes if present (DurableActivityTrigger may include them)
        String cleanUrl = url.replaceAll("^\"|\"$", "");

        try {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(cleanUrl))
                .GET()
                .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            String content = response.body();

            // Extract page title
            Pattern pattern = Pattern.compile("<title[^>]*>([^<]+?)\\s*\\|\\s*Microsoft Learn</title>", Pattern.CASE_INSENSITIVE);
            Matcher matcher = pattern.matcher(content);

            return matcher.find() ? matcher.group(1).trim() : "No title found";
        } catch (Exception ex) {
            return "Error fetching from " + url + ": " + ex.getMessage();
        }
    }

    /**
     * HTTP trigger to start the orchestration.
     */
    @FunctionName("FetchOrchestration_HttpStart")
    public HttpResponseMessage httpStart(
            @HttpTrigger(name = "req", methods = {HttpMethod.GET, HttpMethod.POST}, authLevel = AuthorizationLevel.ANONYMOUS) HttpRequestMessage<Optional<String>> request,
            @DurableClientInput(name = "durableContext") DurableClientContext durableContext,
            final ExecutionContext context) {

        DurableTaskClient client = durableContext.getClient();
        String instanceId = client.scheduleNewOrchestrationInstance("FetchOrchestration");
        context.getLogger().info("Started orchestration with ID = " + instanceId);
        return durableContext.createCheckStatusResponse(request, instanceId);
    }
}
