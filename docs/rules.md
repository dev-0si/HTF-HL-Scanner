# docs/rules.md (global, applies to every prompt, every agent, every project)

## Scope
1. Read this file and the files named in the prompt before coding.
2. Do only the listed tasks, one small chunk at a time. Do not remove, rewrite, refactor or "improve" anything outside SCOPE.
3. If something outside SCOPE blocks you or looks wrong, report it as UNVERIFIED with a proposed fix (file:line, max 5 lines). Do not apply it.

## Testing
4. Test only what proves the change. No extra tests, probes or restarts.
5. Never run two copies of the app. Do not restart the server, change data, or touch test routes unless the prompt says so.
6. If a test fails or a step is blocked: STOP and report. Do not retry with a different approach.

## Evidence Rule
7. Every claim needs raw output with file:line, otherwise write UNVERIFIED with the reason.
8. Write "UNVERIFIED: none" only if every item has raw output.

## Output
9. Reply only in the FINAL REPLY FORMAT from the prompt. Do not repeat the prompt, list your actions, or paste whole files.
10. Show only changed or relevant lines, each with file:line.
11. Cap each raw output at about 15 lines, then "(+N more)". Show full output only if a check failed.
12. Status/health tables: show ONE count line by state (e.g. "10 rows: 10 HEALTHY") unless the prompt changed that code, then show the changed rows only.
13. Keep the final reply as short as the format allows.

## Completion
14. When the task is done: STOP and send the FINAL REPLY FORMAT. Do not start the next task or lock or mark any phase done. The user confirms through the chat assistant.