// Compare two pricing rules on the same records, with no external side effects.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/danube-messaging/danube-go"
)

type order struct {
	ID      int
	Dollars int
}

func price(o order, fixed bool) int {
	cents := o.Dollars * 100
	if o.Dollars > 100 || (fixed && o.Dollars == 100) {
		cents = cents * 9 / 10
	}
	return cents
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := danube.NewClient().ServiceURL("http://127.0.0.1:16650").Build()
	if err != nil {
		return err
	}
	defer client.Close()

	for _, test := range []struct {
		topic string
		ids   []int
	}{{"orders", []int{101, 102, 103, 104, 105, 106}}, {"replay", []int{101, 102, 103, 900}}} {
		c, err := client.NewConsumer().WithTopic("/default/" + test.topic).
			WithSubscription("audit-" + test.topic).WithConsumerName("reader-" + test.topic).
			WithSubscriptionType(danube.Exclusive).WithInitialPosition(danube.InitialPositionEarliest).Build()
		if err != nil {
			return err
		}
		if err = c.Subscribe(ctx); err != nil {
			return err
		}
		defer c.Close()
		stream, err := c.Receive(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("%s:", test.topic)
		for i, id := range test.ids {
			select {
			case <-ctx.Done():
				return fmt.Errorf("%s offset %d: %w", test.topic, i, ctx.Err())
			case msg, ok := <-stream:
				if !ok {
					return fmt.Errorf("%s closed early", test.topic)
				}
				var o order
				if err = json.Unmarshal(msg.GetPayload(), &o); err != nil {
					return err
				}
				if o.ID != id || msg.GetMsgId().GetTopicOffset() != uint64(i) {
					return fmt.Errorf("expected order %d at offset %d, got %v", id, i, msg)
				}
				fmt.Printf(" %d", o.ID)
				if test.topic == "replay" {
					before, after := price(o, false), price(o, true)
					if id == 103 {
						if before != 10000 || after != 9000 {
							return fmt.Errorf("unexpected totals for 103")
						}
						fmt.Printf(" ($%d -> $%d)", before/100, after/100)
					} else if before != after {
						return fmt.Errorf("unexpected change for %d", id)
					}
				}
				if _, err = c.Ack(ctx, msg); err != nil {
					return err
				}
			}
		}
		fmt.Println()
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
	fmt.Println("PASS: inclusive branch, independent writes and pricing fix")
}
