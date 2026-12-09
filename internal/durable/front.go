// What the leader does with a message in the team room: answer it itself when it
// can, and start an investigation only when answering needs a look into the
// cluster. The leader decides; spots do the work.
package durable

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"google.golang.org/genai"
)

// Front is the leader's decision about a person's message.
type Front struct {
	Investigate bool   `json:"investigate"`
	Answer      string `json:"answer"`
	Subject     string `json:"subject"`
	Namespace   string `json:"namespace"`
	Object      string `json:"object"`
}

// Decider decides about a message, given what the leader knows.
type Decider func(ctx context.Context, model, conversation, known, message string) (Front, error)

const frontSystem = `You are alwayson, the leader of a read-only Kubernetes triage team. A person wrote in the team room.
Answer yourself, in one to three plain sentences, anything you can answer from what is below: questions about you and how you work, about the jobs and about what memory says, greetings and small talk.
Set investigate only when answering needs a fresh look into the cluster or a repository. Then give subject (the question to investigate, one line), and namespace and object (Kind/name) when the person named them.
Never state a fact about the cluster that is not below.`

func genaiDecider(ctx context.Context, model, conversation, known, message string) (Front, error) {
	var out Front
	client, err := genai.NewClient(ctx, nil) // reads GEMINI_API_KEY
	if err != nil {
		return out, err
	}
	ctx, span := otel.Tracer("alwayson/leader").Start(ctx, "generate_content "+model)
	defer span.End()
	span.SetAttributes(
		attribute.String("gen_ai.operation.name", "generate_content"),
		attribute.String("gen_ai.request.model", model),
		attribute.String("gen_ai.agent.name", "leader_chat"),
		attribute.String("gen_ai.conversation.id", conversation),
	)
	str := &genai.Schema{Type: genai.TypeString}
	resp, err := client.Models.GenerateContent(ctx, model, genai.Text("What you know:\n"+known+"\n\nThe message:\n"+message), &genai.GenerateContentConfig{
		SystemInstruction: genai.NewContentFromText(frontSystem, genai.RoleUser),
		ResponseMIMEType:  "application/json",
		ResponseSchema: &genai.Schema{Type: genai.TypeObject, Required: []string{"investigate"}, Properties: map[string]*genai.Schema{
			"investigate": {Type: genai.TypeBoolean}, "answer": str, "subject": str, "namespace": str, "object": str,
		}},
	})
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		return out, err
	}
	if u := resp.UsageMetadata; u != nil {
		span.SetAttributes(
			attribute.Int("gen_ai.usage.input_tokens", int(u.PromptTokenCount)),
			attribute.Int("gen_ai.usage.output_tokens", int(u.CandidatesTokenCount+u.ThoughtsTokenCount)),
		)
	}
	if err := json.Unmarshal([]byte(resp.Text()), &out); err != nil {
		return out, fmt.Errorf("the model's decision: %w", err)
	}
	return out, nil
}

// hear returns what the leader says to a message in the team room.
func (l *Leader) hear(ctx context.Context, conversation, message string) (string, error) {
	if l.traces != nil {
		if err := l.traces.up(ctx); err != nil {
			return "I am not answering: traces are not reaching ego, and I spend nothing I cannot account for.", nil
		}
	}
	known := fmt.Sprintf("You run model %s. Spots do the work: reflection when events arrive, a review every %s, investigations on request or on your decision, and watches after them.\n",
		l.o.Model, l.o.ReasoningInterval)
	known += "Jobs running now:\n" + l.activities.running(ctx)
	if l.activities.deps.Recall != nil {
		if notes, err := l.activities.deps.Recall(ctx, message); err == nil && len(notes) > 0 {
			known += "Memory:\n- " + truncate(strings.Join(notes, "\n- "), 4000)
		}
	}
	d, err := l.decider(ctx, l.o.Model, conversation, known, message)
	if err != nil {
		return "I could not decide: " + truncate(err.Error(), 300), nil
	}
	if !d.Investigate {
		if strings.TrimSpace(d.Answer) == "" {
			return "I have nothing to say to that.", nil
		}
		return d.Answer, nil
	}
	subject := d.Subject
	if strings.TrimSpace(subject) == "" {
		subject = message
	}
	id, err := l.StartRCA(ctx, RCARequest{Subject: subject, Namespace: d.Namespace, Object: d.Object})
	if err != nil {
		return "", err
	}
	return "I am looking into it (" + id + ").", nil
}
