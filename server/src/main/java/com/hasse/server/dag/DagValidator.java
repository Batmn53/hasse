package com.hasse.server.dag;

import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.config.HasseProperties;
import com.hasse.server.dag.ValidatedDag.NormalizedEdge;
import com.hasse.server.dag.ValidatedDag.NormalizedTask;
import com.hasse.server.support.CanonicalJson;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * Validates submitted workflow DAG definitions before persistence:
 * <ul>
 *   <li>Validates workflow and task identifiers, types, retry/timeout bounds</li>
 *   <li>Enforces configurable graph size limits (minTasks, maxTasks, maxEdges)</li>
 *   <li>Rejects duplicate task keys, duplicate edges, self-loops, and unknown parents</li>
 *   <li>Detects cycles via Kahn's algorithm and extracts an explicit cycle path for diagnostics</li>
 *   <li>Produces deterministic canonical JSON and SHA-256 checksum for idempotent versioning</li>
 * </ul>
 */
@Component
public class DagValidator {

    private static final Pattern IDENTIFIER_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]{1,128}$");
    private static final Pattern TASK_TYPE_PATTERN = Pattern.compile("^[a-zA-Z0-9._:/-]{1,255}$");
    private static final int MAX_CONFIGURABLE_ATTEMPTS = 100;

    private final HasseProperties properties;
    private final CanonicalJson canonicalJson;

    public DagValidator(HasseProperties properties, CanonicalJson canonicalJson) {
        this.properties = properties;
        this.canonicalJson = canonicalJson;
    }

    public ValidatedDag validate(CreateWorkflowRequest request) {
        if (request == null) {
            throw new DagValidationException("Workflow definition request body must not be null");
        }

        List<String> errors = new ArrayList<>();
        String name = request.name() == null ? "" : request.name().trim();
        if (!IDENTIFIER_PATTERN.matcher(name).matches()) {
            errors.add("Workflow name must match ^[a-zA-Z0-9._-]{1,128}$");
        }

        List<TaskSpec> rawTasks = request.tasks();
        if (rawTasks == null || rawTasks.isEmpty()) {
            throw new DagValidationException(
                    "Workflow '%s' must contain at least %d task(s)".formatted(name, properties.dag().minTasks()),
                    List.of("tasks list must contain at least %d task(s)".formatted(properties.dag().minTasks()))
            );
        }

        if (rawTasks.size() < properties.dag().minTasks()) {
            errors.add("Task count %d is below minimum %d".formatted(rawTasks.size(), properties.dag().minTasks()));
        }
        if (rawTasks.size() > properties.dag().maxTasks()) {
            errors.add("Task count %d exceeds maximum allowed %d".formatted(rawTasks.size(), properties.dag().maxTasks()));
        }

        Map<String, TaskSpec> tasksByKey = new LinkedHashMap<>();
        Map<String, NormalizedTask> normalizedByKey = new LinkedHashMap<>();
        int totalEdges = 0;

        for (int i = 0; i < rawTasks.size(); i++) {
            TaskSpec spec = rawTasks.get(i);
            if (spec == null) {
                errors.add("Task at index %d must not be null".formatted(i));
                continue;
            }

            String taskKey = spec.taskKey() == null ? "" : spec.taskKey().trim();
            if (!IDENTIFIER_PATTERN.matcher(taskKey).matches()) {
                errors.add("Task at index %d has invalid taskKey '%s' (must match ^[a-zA-Z0-9._-]{1,128}$)"
                        .formatted(i, spec.taskKey()));
                continue;
            }

            if (tasksByKey.containsKey(taskKey)) {
                errors.add("Duplicate taskKey '%s'".formatted(taskKey));
                continue;
            }
            tasksByKey.put(taskKey, spec);

            String taskType = spec.taskType() == null ? "" : spec.taskType().trim();
            if (!TASK_TYPE_PATTERN.matcher(taskType).matches()) {
                errors.add("Task '%s' has invalid taskType '%s' (must match ^[a-zA-Z0-9._:/-]{1,255}$)"
                        .formatted(taskKey, spec.taskType()));
            }

            int maxAttempts = spec.retryPolicy() != null && spec.retryPolicy().maxAttempts() != null
                    ? spec.retryPolicy().maxAttempts()
                    : properties.defaults().maxAttempts();
            long baseDelayMs = spec.retryPolicy() != null && spec.retryPolicy().baseDelayMs() != null
                    ? spec.retryPolicy().baseDelayMs()
                    : properties.defaults().baseDelayMs();
            long maxDelayMs = spec.retryPolicy() != null && spec.retryPolicy().maxDelayMs() != null
                    ? spec.retryPolicy().maxDelayMs()
                    : properties.defaults().maxDelayMs();
            long timeoutMs = spec.timeoutMs() != null
                    ? spec.timeoutMs()
                    : properties.defaults().timeoutMs();

            if (maxAttempts < 1 || maxAttempts > MAX_CONFIGURABLE_ATTEMPTS) {
                errors.add("Task '%s' maxAttempts=%d must be between 1 and %d"
                        .formatted(taskKey, maxAttempts, MAX_CONFIGURABLE_ATTEMPTS));
            }
            if (baseDelayMs < 0) {
                errors.add("Task '%s' baseDelayMs=%d must be >= 0".formatted(taskKey, baseDelayMs));
            }
            if (maxDelayMs < baseDelayMs) {
                errors.add("Task '%s' maxDelayMs=%d must be >= baseDelayMs=%d"
                        .formatted(taskKey, maxDelayMs, baseDelayMs));
            }
            if (timeoutMs <= 0) {
                errors.add("Task '%s' timeoutMs=%d must be > 0".formatted(taskKey, timeoutMs));
            }

            JsonNode defaultPayload = spec.defaultPayload();
            if (defaultPayload != null && !defaultPayload.isNull() && !defaultPayload.isObject()) {
                errors.add("Task '%s' defaultPayload must be a JSON object if provided".formatted(taskKey));
            }
            String defaultPayloadJson = canonicalJson.canonicalize(defaultPayload);

            List<String> deps = new ArrayList<>();
            Set<String> seenDeps = new HashSet<>();
            if (spec.dependsOn() != null) {
                for (String rawParent : spec.dependsOn()) {
                    if (rawParent == null || rawParent.isBlank()) {
                        errors.add("Task '%s' contains null or blank dependency key".formatted(taskKey));
                        continue;
                    }
                    String parentKey = rawParent.trim();
                    if (parentKey.equals(taskKey)) {
                        errors.add("Task '%s' cannot depend on itself".formatted(taskKey));
                        continue;
                    }
                    if (!seenDeps.add(parentKey)) {
                        errors.add("Task '%s' lists duplicate dependency '%s'".formatted(taskKey, parentKey));
                        continue;
                    }
                    deps.add(parentKey);
                    totalEdges++;
                }
            }
            Collections.sort(deps);

            normalizedByKey.put(taskKey, new NormalizedTask(
                    taskKey,
                    taskType,
                    defaultPayloadJson,
                    List.copyOf(deps),
                    maxAttempts,
                    baseDelayMs,
                    maxDelayMs,
                    timeoutMs
            ));
        }

        if (totalEdges > properties.dag().maxEdges()) {
            errors.add("Edge count %d exceeds maximum allowed %d".formatted(totalEdges, properties.dag().maxEdges()));
        }

        // Verify all declared dependencies reference known tasks within the workflow
        for (NormalizedTask task : normalizedByKey.values()) {
            for (String parentKey : task.dependsOn()) {
                if (!normalizedByKey.containsKey(parentKey)) {
                    errors.add("Task '%s' references unknown dependency '%s'".formatted(task.taskKey(), parentKey));
                }
            }
        }

        if (!errors.isEmpty()) {
            throw new DagValidationException(String.join("; ", errors), errors);
        }

        // Build adjacency list (parent -> children) and in-degree map for Kahn's topological sort
        Map<String, List<String>> childrenByParent = new LinkedHashMap<>();
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        List<NormalizedEdge> edges = new ArrayList<>(totalEdges);

        for (String taskKey : normalizedByKey.keySet()) {
            childrenByParent.put(taskKey, new ArrayList<>());
            inDegree.put(taskKey, 0);
        }
        for (NormalizedTask task : normalizedByKey.values()) {
            for (String parentKey : task.dependsOn()) {
                childrenByParent.get(parentKey).add(task.taskKey());
                inDegree.compute(task.taskKey(), (k, v) -> v + 1);
                edges.add(new NormalizedEdge(parentKey, task.taskKey()));
            }
        }
        for (List<String> children : childrenByParent.values()) {
            Collections.sort(children);
        }
        edges.sort(Comparator.comparing(NormalizedEdge::parentTaskKey).thenComparing(NormalizedEdge::childTaskKey));

        PriorityQueue<String> ready = new PriorityQueue<>();
        for (var entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                ready.add(entry.getKey());
            }
        }

        List<String> topoOrder = new ArrayList<>(normalizedByKey.size());
        while (!ready.isEmpty()) {
            String current = ready.poll();
            topoOrder.add(current);
            for (String child : childrenByParent.get(current)) {
                int updated = inDegree.compute(child, (k, v) -> v - 1);
                if (updated == 0) {
                    ready.add(child);
                }
            }
        }

        if (topoOrder.size() != normalizedByKey.size()) {
            List<String> cyclePath = findCyclePath(normalizedByKey.keySet(), childrenByParent, inDegree);
            String cycleDescription = String.join(" -> ", cyclePath);
            throw new DagValidationException(
                    "Cycle detected in workflow DAG: " + cycleDescription,
                    List.of("Cycle detected in workflow DAG: " + cycleDescription)
            );
        }

        List<NormalizedTask> sortedTasks = normalizedByKey.values().stream()
                .sorted(Comparator.comparing(NormalizedTask::taskKey))
                .toList();

        String description = request.description() == null ? null : request.description().trim();
        String definitionJson = buildCanonicalDefinitionJson(name, description, sortedTasks);
        String checksum = canonicalJson.sha256Hex(definitionJson);

        return new ValidatedDag(
                name,
                description,
                sortedTasks,
                List.copyOf(edges),
                List.copyOf(topoOrder),
                definitionJson,
                checksum
        );
    }

    private List<String> findCyclePath(
            Set<String> allKeys,
            Map<String, List<String>> childrenByParent,
            Map<String, Integer> remainingInDegree
    ) {
        // 0 = unvisited, 1 = visiting (on active stack), 2 = fully explored
        Map<String, Integer> color = new HashMap<>();
        Deque<String> stack = new ArrayDeque<>();
        List<String> candidates = allKeys.stream()
                .filter(k -> remainingInDegree.getOrDefault(k, 0) > 0)
                .sorted()
                .toList();

        for (String start : candidates) {
            if (color.getOrDefault(start, 0) == 0) {
                List<String> cycle = dfsCycle(start, childrenByParent, color, stack);
                if (!cycle.isEmpty()) {
                    return cycle;
                }
            }
        }
        return List.of("unknown-cycle");
    }

    private List<String> dfsCycle(
            String node,
            Map<String, List<String>> childrenByParent,
            Map<String, Integer> color,
            Deque<String> stack
    ) {
        color.put(node, 1);
        stack.addLast(node);

        for (String next : childrenByParent.getOrDefault(node, List.of())) {
            int nextColor = color.getOrDefault(next, 0);
            if (nextColor == 1) {
                List<String> path = new ArrayList<>();
                boolean capture = false;
                for (String item : stack) {
                    if (item.equals(next)) {
                        capture = true;
                    }
                    if (capture) {
                        path.add(item);
                    }
                }
                path.add(next);
                return path;
            }
            if (nextColor == 0) {
                List<String> found = dfsCycle(next, childrenByParent, color, stack);
                if (!found.isEmpty()) {
                    return found;
                }
            }
        }

        stack.removeLast();
        color.put(node, 2);
        return List.of();
    }

    private String buildCanonicalDefinitionJson(String name, String description, List<NormalizedTask> sortedTasks) {
        Map<String, Object> root = new TreeMap<>();
        root.put("name", name);
        if (description != null) {
            root.put("description", description);
        }
        List<Map<String, Object>> taskList = new ArrayList<>(sortedTasks.size());
        for (NormalizedTask task : sortedTasks) {
            Map<String, Object> entry = new TreeMap<>();
            entry.put("taskKey", task.taskKey());
            entry.put("taskType", task.taskType());
            entry.put("defaultPayload", canonicalJson.parseTree(task.defaultPayloadJson()));
            entry.put("dependsOn", task.dependsOn());
            entry.put("maxAttempts", task.maxAttempts());
            entry.put("baseDelayMs", task.baseDelayMs());
            entry.put("maxDelayMs", task.maxDelayMs());
            entry.put("timeoutMs", task.timeoutMs());
            taskList.add(entry);
        }
        root.put("tasks", taskList);
        return canonicalJson.canonicalizeObject(root);
    }
}
