package processors_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/kubev2v/migration-event-streamer/internal/processors"
	"github.com/kubev2v/migration-event-streamer/pkg/events"
)

func TestProcessors(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Processors Suite")
}

var _ = Describe("Assessment creation", func() {
	DescribeTable("summarizes classified network rows and their reported VLANs",
		func(ctx SpecContext, networks []events.Network, standard, distributed, vlansAndRanges int) {
			var event events.AssessmentEventPayload
			event.Assessment.MainInventory.Data.Infra.Networks = networks

			result, err := processors.AssessmentCreatedProcessor(ctx, event)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.Assessment.TotalStandardNetworks).To(HaveValue(Equal(standard)))
			Expect(result.Assessment.TotalDistributedNetworks).To(HaveValue(Equal(distributed)))
			Expect(result.Assessment.TotalVLANsAndRanges).To(HaveValue(Equal(vlansAndRanges)))
		},
		Entry("counts normalized types, VLAN zero, and ranges once",
			[]events.Network{
				{Type: " standard ", VlanId: "0"},
				{Type: "distributed", VlanId: " 100-110 "},
				{Type: "DVSWITCH", VlanId: "100-110"},
				{Type: "unsupported", VlanId: "200"},
			},
			1, 2, 2,
		),
		Entry("records zero for an absent type and a blank VLAN",
			[]events.Network{{Type: "standard", VlanId: " "}},
			1, 0, 0,
		),
	)

	It("omits the summary when the event has no network rows", func(ctx SpecContext) {
		result, err := processors.AssessmentCreatedProcessor(ctx, events.AssessmentEventPayload{})
		Expect(err).NotTo(HaveOccurred())
		Expect(result.Assessment.TotalStandardNetworks).To(BeNil())
		Expect(result.Assessment.TotalDistributedNetworks).To(BeNil())
		Expect(result.Assessment.TotalVLANsAndRanges).To(BeNil())
	})
})
