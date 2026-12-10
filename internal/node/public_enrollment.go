package node

import (
	"context"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
)

func (r *Runtime) publicEnrollDataNode(ctx context.Context, session auth.Session, wire *apiv1.EnrollDataNodeRequest) (*apiv1.EnrollDataNodeResponse, error) {
	input, err := apicontract.NormalizeEnrollmentRequest(wire)
	if err != nil {
		return nil, contractStatus(err)
	}
	command := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: meta.ClusterUID(wire.GetClusterUid()), MetaGroupUID: r.options.MetaGroupUID, Admin: publicAdminContext(session, wire.GetActionId(), wire.GetReason()), EnrollDataNode: &input}
	result, err := r.proposeAdmin(ctx, session, command, wire.GetActionId(), "", string(input.NodeUID))
	if err != nil {
		return nil, err
	}
	return &apiv1.EnrollDataNodeResponse{Result: result}, nil
}
