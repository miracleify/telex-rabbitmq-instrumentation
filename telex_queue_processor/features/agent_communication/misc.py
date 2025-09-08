dummy_workflow = {
    "id": "pdf-to-content-suite",
    "name": "PDF to Content Suite",
    "tags": ["something", "something"],
    "meta": {},
    "short_description": "something something",
    "long_description": "more stuff",
    "agents": [
        {
            "id": "pdf-to-markdown",
            "type": "agent",
            "url": "https://markdown-agent.com",
            "name": "PDF to Markdown",
            "responseMode": "streaming",
            "maxRetries": 3,
            "timeout": 600000,
        },
        {
            "id": "pptx-creator",
            "type": "agent",
            "url": "https://pptx-agent.com",
            "name": "PPTX Creator",
            "responseMode": "webhook",
            "maxRetries": 2,
            "timeout": 300000,
        },
        {
            "id": "mailer",
            "type": "agent",
            "url": "https://mailer-agent.com",
            "name": "Email Sender",
            "responseMode": "polling",
            "maxRetries": 3,
            "timeout": 60000,
        },
        {
            "id": "podcast-creator",
            "type": "agent",
            "url": "https://podcast-agent.com",
            "name": "Podcast Creator",
            "responseMode": "webhook",
            "maxRetries": 3,
            "timeout": 300000,
        },
        {
            "id": "spotify-uploader",
            "type": "agent",
            "url": "https://spotify-agent.com",
            "name": "Spotify Uploader",
            "responseMode": "webhook",
            "maxRetries": 2,
            "timeout": 120000,
        },
    ],
    "connections": [
        {"from": "pdf-to-markdown", "to": "pptx-creator", "condition": "success"},
        {
            "from": "pdf-to-markdown",
            "to": "podcast-creator",
            "condition": "success",
        },
        {"from": "pptx-creator", "to": "mailer", "condition": "success"},
        {
            "from": "podcast-creator",
            "to": "spotify-uploader",
            "condition": "success",
        },
    ],
    "settings": {
        "maxExecutionTime": 3600000,
        "retryPolicy": "exponential",
        "errorHandling": "stop",
    },
}


dummy_workflow2 = {
    "id": "pdf-to-audio",
    "name": "PDF to Audio",
    "tags": ["something", "something"],
    "meta": {},
    "short_description": "Text to speech workflow from a pdf",
    "long_description": "more stuff",
    "agents": [
        {
            "id": "5aa0497e-b277-5289-91be-c894e65a0589",
            "type": "agent",
            # "url": "https://system-integration.telex.im/pdf-workflow-agents/pdf-to-markdown",
            "url": "https://tailservice.osinachi.me/pdf-to-markdown/",
            "name": "PDF to Markdown",
            "responseMode": "webhook",
            "maxRetries": 3,
            "timeout": 600000,
        },
        {
            "id": "b6f34919-d876-5ac8-9b82-0a4723d91658",
            "type": "agent",
            # "url": "http://system-integration.telex.im/pdf-workflow-agents/text-to-speech",
            "url": "https://tailservice.osinachi.me/text-to-speech/",
            "name": "Text to Speech",
            "responseMode": "webhook",
            "maxRetries": 2,
            "timeout": 300000,
        },
    ],
    "connections": [
        {"from": "5aa0497e-b277-5289-91be-c894e65a0589", "to": "b6f34919-d876-5ac8-9b82-0a4723d91658", "condition": "success"},
    ],
    "settings": {
        "maxExecutionTime": 3600000,
        "retryPolicy": "exponential",
        "errorHandling": "stop",
    },
}

n8n_native_format = {
  "name": "My workflow 2",
  "nodes": [
    {
      "parameters": {
        "options": {}
      },
      "type": "@n8n/n8n-nodes-langchain.chatTrigger",
      "typeVersion": 1.3,
      "position": [
        -784,
        -48
      ],
      "id": "41504d93-c14b-4a9d-839d-0a4bf2bfa9bb",
      "name": "When chat message received",
      "webhookId": "4066d396-39aa-4653-88fd-ddbfdb4c7a07"
    },
    {
      "parameters": {
        "modelId": {
          "__rl": True,
          "value": "openai/gpt-4o-mini",
          "mode": "id"
        },
        "messages": {
          "values": [
            {
              "content": "You are a pptx creator. Given input data, you format in slides format that can be easily copied to a power point template.",
              "role": "system"
            },
            {
              "content": "={{ $json.message.content }}"
            }
          ]
        },
        "options": {}
      },
      "type": "@n8n/n8n-nodes-langchain.openAi",
      "typeVersion": 1.8,
      "position": [
        -208,
        -32
      ],
      "id": "158dfc04-39bc-4e6d-ab04-3040eb315812",
      "name": "message-gpt-4o-mini",
      "credentials": {
        "openAiApi": {
          "id": "Xf0QYXKP53Ul52FT",
          "name": "OpenAi account 3"
        }
      }
    },
    {
      "parameters": {
        "modelId": {
          "__rl": True,
          "value": "qwen/qwen3-coder:free",
          "mode": "id"
        },
        "messages": {
          "values": [
            {
              "content": "={{ $json.chatInput }}"
            }
          ]
        },
        "options": {}
      },
      "type": "@n8n/n8n-nodes-langchain.openAi",
      "typeVersion": 1.8,
      "position": [
        -512,
        -32
      ],
      "id": "3b78576b-33ab-4068-a6dd-572f4644c6a8",
      "name": "message-qwen-3-coder",
      "credentials": {
        "openAiApi": {
          "id": "Xf0QYXKP53Ul52FT",
          "name": "OpenAi account 3"
        }
      }
    },
    {
      "parameters": {
        "modelId": {
          "__rl": True,
          "value": "google/gemini-2.5-flash-lite",
          "mode": "id"
        },
        "messages": {
          "values": [
            {
              "content": "Given some content, you generate it in a casual email format",
              "role": "system"
            },
            {
              "content": "={{ $json.message.content }}"
            }
          ]
        },
        "options": {}
      },
      "type": "@n8n/n8n-nodes-langchain.openAi",
      "typeVersion": 1.8,
      "position": [
        144,
        -32
      ],
      "id": "df78a157-c73c-454f-bb33-fd61a3c7fb9d",
      "name": "message-gemini-2.5-flash-lite",
      "credentials": {
        "openAiApi": {
          "id": "Xf0QYXKP53Ul52FT",
          "name": "OpenAi account 3"
        }
      }
    }
  ],
  "pinData": {},
  "connections": {
    "When chat message received": {
      "main": [
        [
          {
            "node": "message-qwen-3-coder",
            "type": "main",
            "index": 0
          }
        ]
      ]
    },
    "message-gpt-4o-mini": {
      "main": [
        [
          {
            "node": "message-gemini-2.5-flash-lite",
            "type": "main",
            "index": 0
          }
        ]
      ]
    },
    "message-qwen-3-coder": {
      "main": [
        [
          {
            "node": "message-gpt-4o-mini",
            "type": "main",
            "index": 0
          }
        ]
      ]
    }
  },
  "active": False,
  "settings": {
    "executionOrder": "v1"
  },
  "versionId": "3479b3c8-672f-4caf-ab48-e4db0a5c349f",
  "meta": {
    "templateCredsSetupCompleted": True,
    "instanceId": "53ff534b572e8b91d70894a7a9841f771ea53ca0d4b7e1654492643937ba1753"
  },
  "id": "QZi3Yx0WbWnwbK8b",
  "tags": []
}


a2a_workflow= {
  "id": "QTi5Yx0WbQnwbK9b",
  "meta": {
    "instanceId": "53ff534b572e8b91d70894a7a9841g771ea53ca0d4h7e1654492643937ba1753",
    "templateCredsSetupCompleted": True
  },
  "name": "Weather Agent workflow with A2A",
  "tags": [],
  "nodes": [
    {
      "id": "41504d93-c14b-4a9d-839d-0a4bf2bfa9bb",
      "name": "When chat message received",
      "type": "@n8n/n8n-nodes-langchain.chatTrigger",
      "position": [
        -784,
        -48
      ],
      "webhookId": "4066d396-39aa-4653-88fd-ddbfdb4c7a07",
      "parameters": {
        "options": {}
      },
      "typeVersion": 1.3
    },
    {
      "id": "28fc4335-e89f-442e-881a-a83a09c162c8",
      "name": "a2a-weather",
      "type": "a2a/a2a-weather",
      "position": [
        -208,
        -32
      ],
      "parameters": {
        "url": "https://agents.telex.im/weather-a2a/",
        "subskill_schema": {
          "id": "weather",
          "name": "Get current Weather",
          "tags": None,
          "examples": [
            "Abuja",
            "Paris",
            "Rio de Janeiro",
            "Rome"
          ],
          "inputModes": [
            "text/plain"
          ],
          "description": "Responds with the current weather.",
          "outputModes": [
            "text/plain"
          ]
        }
      },
      "typeVersion": 1
    }
  ],
  "active": True,
  "pinData": {},
  "settings": {
    "executionOrder": "v1"
  },
  "versionId": "b7bc7d9b-9232-4ce0-8a34-7ff3400eecdb",
  "connections": {
    "When chat message received": {
      "main": [
        [
          {
            "node": "a2a-weather",
            "type": "main",
            "index": 0
          }
        ]
      ]
    }
  }
}

workflow_with_a2a_chess = {
  "name": "Workflow with A2A chess",
  "nodes": [
    {
      "parameters": {
        "options": {}
      },
      "type": "@n8n/n8n-nodes-langchain.chatTrigger",
      "typeVersion": 1.3,
      "position": [
        -784,
        -48
      ],
      "id": "41504d93-c14b-4a9d-839d-0a4bf2bfa9bb",
      "name": "When chat message received",
      "webhookId": "4066d396-39aa-4653-88fd-ddbfdb4c7a07"
    },
    {
      "parameters": {
        "node_input": "e4",
        "url": "https://system-integration.telex.im/chessagent"
      },
      "type": "a2a/chess-agent",
      "typeVersion": 1.0,
      "position": [
        -208,
        -32
      ],
      "id": "158dfc04-39bc-4e6d-ab04-3040e38dj812",
      "name": "a2a-chess"
    }
  ],
  "pinData": {},
  "connections": {
    "When chat message received": {
      "main": [
        [
          {
            "node": "a2a-chess",
            "type": "main",
            "index": 0
          }
        ]
      ]
    }
  },
  "active": False,
  "settings": {
    "executionOrder": "v1"
  },
  "versionId": "3479b3c8-672f-4caf-ab48-e4db0a5c349f",
  "meta": {
    "templateCredsSetupCompleted": True,
    "instanceId": "53ff534b572e8b91d70894a7a9841f771ea53ca0d4b7e1654492643937ba1753"
  },
  "id": "QZi3Yx0WbWnwbK8b",
  "tags": []
}

