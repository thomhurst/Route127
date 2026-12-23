// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/admin/admin_client_test.go
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

package interop

import (
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
	"github.com/stretchr/testify/require"
)

func TestFilterWithARule(t *testing.T) {
	ctx := startScenario(t, 14)
	topic, subscription := entityName(14, ""), "filtered"
	administration := newAdministrationClient(t)
	listRules := func() []admin.RuleProperties {
		var rules []admin.RuleProperties
		pager := administration.NewListRulesPager(topic, subscription, nil)
		for pager.More() {
			page, err := pager.NextPage(ctx)
			require.NoError(t, err)
			rules = append(rules, page.Rules...)
		}
		return rules
	}

	// This client has no rule manager, so it manages the rules over HTTP.
	_, err := administration.CreateRule(ctx, topic, subscription, &admin.CreateRuleOptions{
		Name:   to.Ptr("red"),
		Filter: &admin.SQLFilter{Expression: "color = 'red'"},
	})
	require.NoError(t, err)
	rules := listRules()
	require.Len(t, rules, 2)
	require.ElementsMatch(t, []string{"$Default", "red"}, []string{rules[0].Name, rules[1].Name})
	_, err = administration.DeleteRule(ctx, topic, subscription, "$Default", nil)
	require.NoError(t, err)
	rules = listRules()
	require.Len(t, rules, 1)
	require.Equal(t, "red", rules[0].Name)
	require.IsType(t, &admin.SQLFilter{}, rules[0].Filter)
	require.Equal(t, "color = 'red'", rules[0].Filter.(*admin.SQLFilter).Expression)

	client := newClient(t, azservicebus.ClientOptions{RetryOptions: noRetries})
	sender := newSender(t, client, topic)
	for number, color := range []string{"red", "blue", "red", "green"} {
		require.NoError(t, sender.SendMessage(ctx, &azservicebus.Message{
			Body:                  []byte(numbers(4)[number]),
			ApplicationProperties: map[string]any{"color": color},
		}, nil))
	}
	receiver, err := client.NewReceiverForSubscription(topic, subscription, nil)
	require.NoError(t, err)
	received := receiveExactly(t, ctx, receiver, 2)
	require.Equal(t, []string{"0", "2"}, bodies(received))
	completeAll(t, ctx, receiver, received)
}

func TestCreateReadAndDeleteAQueue(t *testing.T) {
	ctx := startScenario(t, 19)
	name := entityName(19, "")
	administration := newAdministrationClient(t)

	created, err := administration.CreateQueue(ctx, name, &admin.CreateQueueOptions{
		Properties: &admin.QueueProperties{MaxDeliveryCount: to.Ptr(int32(7))},
	})
	require.NoError(t, err)
	require.Equal(t, name, created.QueueName)

	read, err := administration.GetQueue(ctx, name, nil)
	require.NoError(t, err)
	require.NotNil(t, read)
	require.Equal(t, to.Ptr(int32(7)), read.MaxDeliveryCount)

	_, err = administration.DeleteQueue(ctx, name, nil)
	require.NoError(t, err)
	// The client returns nil without an error for a queue that does not exist.
	read, err = administration.GetQueue(ctx, name, nil)
	require.NoError(t, err)
	require.Nil(t, read)
}
