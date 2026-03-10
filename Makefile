.PHONY: all build docker push deploy clean test

REGISTRY ?= localhost:5000
IMAGE_NAME ?= csi-driver
TAG ?= latest

all: build docker

build:
	go build -o bin/csi-driver

docker:
	docker build -t $(REGISTRY)/$(IMAGE_NAME):$(TAG) .

push:
	docker push $(REGISTRY)/$(IMAGE_NAME):$(TAG)

deploy:
	kubectl apply -f deploy/kubernetes/

undeploy:
	kubectl delete -f deploy/kubernetes/

test:
	go test -v ./...

clean:
	rm -rf bin/
	go clean

.PHONY: deploy-snapshot-crds
deploy-snapshot-crds:
	kubectl apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/master/client/config/crd/snapshot.storage.k8s.io_volumesnapshotclasses.yaml
	kubectl apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/master/client/config/crd/snapshot.storage.k8s.io_volumesnapshotcontents.yaml
	kubectl apply -f https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/master/client/config/crd/snapshot.storage.k8s.io_volumesnapshots.yaml
