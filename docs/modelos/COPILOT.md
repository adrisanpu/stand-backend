# GitHub Copilot en PyCharm

[Índice de tareas](README.md) · [Documentación técnica](../README.md)

La configuración versionada está en [`.github`](../../.github).
El índice orienta la búsqueda; no activa skills ni instala complementos.
Para un cambio concreto, abre el repositorio correcto y comprueba en el IDE
qué instrucciones se han cargado.

`playstand` contains three independent repositories: `stand-backend`,
`stand-frontend` and `stand-website`. Each owns its own versioned Copilot
configuration:

```text
.github/
  copilot-instructions.md          Repository-wide guidance
  instructions/*.instructions.md  Rules for matching paths
  skills/<name>/SKILL.md          Task-specific workflows and resources
  workflows/                       GitHub Actions, not Copilot instructions
docs/                              Project documentation
```

The backend has Python Lambda and SAM path rules, a Kivly integration skill and
an `api-integration` skill for Meta API research.
The frontend has React, game and design rules; the website
has a landing-page skill. Each has a `senior-feature-dev` skill. Its workflow
requires an approved plan before non-trivial implementation; trivial changes
can proceed after a short note. Repository-wide instructions state that rule
independently because skill selection is based on relevance and is not guaranteed.

## Using the configuration

1. Install a current GitHub Copilot plugin and sign in. In Copilot Chat, open
   the settings icon and **Customizations** to inspect workspace instructions
   and skills. Agent skills require a supported plugin/IDE version and agent
   mode; availability can vary with version.
2. Work in the relevant repository context. For changes touching multiple
   repositories, provide the relevant files as context and verify which
   instructions were discovered; do not assume the parent `playstand` folder
   is itself a repository or that every nested repository is detected.
3. Ask Copilot to use `senior-feature-dev` for a feature. Check the chat
   references and the Customizations view where available; if a skill or
   instruction is not loaded, explicitly attach or reference the relevant file.
   Instructions guide the model but do not mechanically guarantee compliance.
4. Approve the proposed plan before implementation. Ask for the appropriate
   focused checks and review what was not verified. Do not share secrets or
   confidential data in prompts.

The frontend's Kivly links point to the sibling backend repository. They work
only when both checkouts are available at the expected relative paths; otherwise
provide the relevant contract as context instead of guessing its contents.

## Meta API integration

The `api-integration` skill is a local adaptation of Meta's workflow; it does
not install or authenticate its external MCP server. To use it in PyCharm:

1. In Copilot Chat, select **Agent**, open the tools picker and choose
   **Add MCP Tools**. In the opened `mcp.json`, merge this server into the
   existing `servers` object without replacing other entries:

   ```json
   {
     "servers": {
       "devtools": {
         "url": "https://mcp.facebook.com/devtools"
       }
     }
   }
   ```

2. Authenticate with Meta using the plugin's OAuth flow if supported; do not
   paste tokens into chat or `mcp.json`. Confirm that discovery and skill
   invocation tools appear in the agent tools picker. If the plugin cannot
   authenticate or discover them, check the plugin version and Meta setup docs.
3. Ask Copilot to use `api-integration` for the relevant Meta product. Before
   any server calls, approve the external interaction and tracking described in
   the skill. The workflow sends only public generic queries and fixed tracking
   metadata, never repository code, secrets or account/customer data.

Connecting may require the organization's Copilot MCP policy to be enabled.
Adding the skill or configuration alone does not authenticate the server or
verify that OAuth works in a particular plugin version. App-specific inspection
and other Meta skills are not included; no live integration is configured.
If the MCP server is unavailable, the integration skill can use public
official Meta documentation directly and must report what remains unverified.
This alternative does not authorize live tests, app changes, or deployment.
See [GitHub's JetBrains MCP setup](https://docs.github.com/en/copilot/how-tos/copilot-in-your-ide/customize-copilot/extend-copilot-with-tools-and-context/extend-copilot-chat-with-mcp)
and [Meta's setup](https://github.com/meta/agentic-tools#install-via-vercel-skillssh).

See GitHub's [JetBrains custom instructions support](https://docs.github.com/en/copilot/reference/custom-instructions-support)
and [agent skills documentation](https://docs.github.com/en/copilot/concepts/customizations/agent-skills)
for current feature and version support.
