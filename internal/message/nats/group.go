package nats

import (
	E "github.com/IBM/fp-go/v2/either"
	fperrors "github.com/IBM/fp-go/v2/errors"
	F "github.com/IBM/fp-go/v2/function"
	J "github.com/IBM/fp-go/v2/json"
	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
)

type bytePublisher interface {
	Publish(subj string, data []byte) error
}

var (
	marshalGroupFault = fperrors.OnError("error in marshaling annotation group")
	publishGroupFault = fperrors.OnError("error in publishing annotation group through nats")
)

// PublishGroup publishes an annotation group as JSON using the given subject.
func (n *natsPublisher) PublishGroup(
	subj string,
	grp *annotation.TaggedAnnotationGroup,
) error {
	return publishGroupJSON(n.conn, subj, grp)
}

// publishGroupJSON marshals grp to JSON and sends the bytes to subj.
func publishGroupJSON(
	pub bytePublisher,
	subj string,
	grp *annotation.TaggedAnnotationGroup,
) error {
	send := F.Bind1st(pub.Publish, subj)

	return F.Pipe4(
		grp,
		J.Marshal[*annotation.TaggedAnnotationGroup],
		E.MapLeft[[]byte](marshalGroupFault),
		E.Chain(F.Bind1st(sendGroupBytes, send)),
		E.ToError[[]byte],
	)
}

// sendGroupBytes calls send on data and wraps a transport fault.
func sendGroupBytes(send func([]byte) error, data []byte) E.Either[error, []byte] {
	return F.Pipe2(
		data,
		E.FromError(send),
		E.MapLeft[[]byte](publishGroupFault),
	)
}
