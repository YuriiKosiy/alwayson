package client

import "github.com/modelcontextprotocol/go-sdk/mcp"

// Transport returns the MCP transport for spec, for callers that run their own
// MCP client (the ADK toolsets of a spot).
func Transport(spec ServerSpec) (mcp.Transport, error) { return transportFor(spec) }
