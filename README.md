# Fullstack React + Python + AI Native — Demo App

Application fullstack complete : React 18 frontend, FastAPI backend Python, et streaming GPT-4o natif. Demo de mes capacites en developpement AI-native end-to-end.

## Stack technique

- Frontend: React 18 + TypeScript + TailwindCSS
- - Backend: Python 3.11 + FastAPI + Uvicorn
  - - IA: OpenAI GPT-4o streaming (Server-Sent Events)
    - - Auth: JWT avec python-jose
      - - DB: PostgreSQL + SQLAlchemy async
        - - DevOps: Docker Compose + GitHub Actions CI/CD
         
          - ## Features
         
          - - Chat IA en streaming token-by-token via SSE
            - - Historique de conversations stocke en PostgreSQL
              - - Authentification JWT complete (login, refresh, routes protegees)
                - - API REST typee avec Pydantic v2
                  - - Etat global React avec Zustand
                   
                    - ## Backend FastAPI — Streaming IA
                   
                    - ```python
                      # backend/app/routers/chat.py
                      from fastapi import APIRouter, Depends
                      from fastapi.responses import StreamingResponse
                      from pydantic import BaseModel
                      from typing import AsyncGenerator
                      import json

                      router = APIRouter(prefix="/chat", tags=["chat"])

                      class MessageRequest(BaseModel):
                          message: str
                          conversation_id: str | None = None

                      async def event_generator(message: str, history: list) -> AsyncGenerator[str, None]:
                          async for token in stream_chat_completion(message, history):
                              yield f"data: {json.dumps({'token': token})}\n\n"
                          yield "data: [DONE]\n\n"

                      @router.post("/stream")
                      async def stream_chat(request: MessageRequest, user=Depends(get_current_user)):
                          history = await get_conversation_history(request.conversation_id)
                          return StreamingResponse(event_generator(request.message, history),
                              media_type="text/event-stream", headers={"Cache-Control": "no-cache"})
                      ```

                      ```python
                      # backend/app/services/openai_service.py
                      from openai import AsyncOpenAI
                      import os

                      client = AsyncOpenAI(api_key=os.environ["OPENAI_API_KEY"])

                      async def stream_chat_completion(user_message: str, history: list[dict]):
                          messages = [{"role": "system", "content": "You are a helpful AI assistant."}, *history,
                                      {"role": "user", "content": user_message}]
                          stream = await client.chat.completions.create(model="gpt-4o", messages=messages, stream=True)
                          async for chunk in stream:
                              if chunk.choices[0].delta.content:
                                  yield chunk.choices[0].delta.content
                      ```

                      ## Frontend React — Hook Streaming

                      ```typescript
                      // frontend/src/hooks/useStreamingChat.ts
                      import { useState, useCallback } from 'react';
                      import { useChatStore } from '../store/chatStore';

                      export function useStreamingChat() {
                        const [isStreaming, setIsStreaming] = useState(false);
                        const { addMessage, updateLastMessage } = useChatStore();

                        const sendMessage = useCallback(async (userMessage: string) => {
                          addMessage({ role: 'user', content: userMessage });
                          addMessage({ role: 'assistant', content: '' });
                          setIsStreaming(true);
                          try {
                            const response = await fetch('/api/chat/stream', {
                              method: 'POST', headers: { 'Content-Type': 'application/json' },
                              body: JSON.stringify({ message: userMessage })
                            });
                            const reader = response.body.getReader();
                            const decoder = new TextDecoder();
                            let accumulated = '';
                            while (true) {
                              const { done, value } = await reader.read();
                              if (done) break;
                              const lines = decoder.decode(value).split('\n').filter(l => l.startsWith('data: '));
                              for (const line of lines) {
                                const data = line.slice(6);
                                if (data === '[DONE]') break;
                                accumulated += JSON.parse(data).token;
                                updateLastMessage(accumulated);
                              }
                            }
                          } finally { setIsStreaming(false); }
                        }, [addMessage, updateLastMessage]);
                        return { isStreaming, sendMessage };
                      }
                      ```

                      ## Lancement rapide

                      ```bash
                      git clone https://github.com/laurent922618-droid/fullstack-react-python-ai-demo.git
                      cd fullstack-react-python-ai-demo
                      cp .env.example .env  # configurer OPENAI_API_KEY, DATABASE_URL, JWT_SECRET
                      docker-compose up --build
                      ```

                      - Frontend : http://localhost:3000
                      - - Backend API : http://localhost:8000
                        - - Swagger UI : http://localhost:8000/docs
                         
                          - ---

                          Developpe par **David Ben Adiba** - Expert IA & Automatisation | 100% Remote | Disponible immediatement
