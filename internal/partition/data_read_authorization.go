package partition

import (
	"context"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
)

// ReadDataAuthorized 在读取前校验真实Queue权限，并在结果释放前复检。
func (r *Runner) ReadDataAuthorized(ctx context.Context, session auth.Session, q dataquery.Query) (DataReadProof, error) {
	return r.readData(ctx, session, q, true)
}
