Drop the unused `websockets` dependency. No `vercel` module has imported it
since Sandbox moved to `vercel-sandbox`, whose interactive sessions use
`httpx2[ws]`. Applications that import `websockets` directly should declare it
themselves, because installing `vercel` no longer pulls it in.
