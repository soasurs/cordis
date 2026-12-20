package server

import (
	"context"

	"google.golang.org/grpc"

	userv1 "github.com/soasurs/cordis/gen/user/v1"
)

type fakeUserClient struct {
	userv1.UserServiceClient
	createUserRequest  *userv1.CreateUserRequest
	createUserResponse *userv1.CreateUserResponse
	createUserErr      error
	getUserResponse    *userv1.GetUserResponse
	getUserErr         error

	markEmailVerifiedRequest *userv1.MarkEmailVerifiedRequest
	markEmailVerifiedErr     error

	checkEmailAvailabilityRequest  *userv1.CheckEmailAvailabilityRequest
	checkEmailAvailabilityResponse *userv1.CheckEmailAvailabilityResponse
	checkEmailAvailabilityErr      error

	updateEmailRequest  *userv1.UpdateEmailRequest
	updateEmailResponse *userv1.UpdateEmailResponse
	updateEmailErr      error
}

func (c *fakeUserClient) CheckEmailAvailability(_ context.Context, req *userv1.CheckEmailAvailabilityRequest, _ ...grpc.CallOption) (*userv1.CheckEmailAvailabilityResponse, error) {
	c.checkEmailAvailabilityRequest = req
	if c.checkEmailAvailabilityErr != nil {
		return nil, c.checkEmailAvailabilityErr
	}
	if c.checkEmailAvailabilityResponse != nil {
		return c.checkEmailAvailabilityResponse, nil
	}
	resp := new(userv1.CheckEmailAvailabilityResponse)
	resp.SetAvailable(true)
	return resp, nil
}

func (c *fakeUserClient) UpdateEmail(_ context.Context, req *userv1.UpdateEmailRequest, _ ...grpc.CallOption) (*userv1.UpdateEmailResponse, error) {
	c.updateEmailRequest = req
	if c.updateEmailErr != nil {
		return nil, c.updateEmailErr
	}
	if c.updateEmailResponse != nil {
		return c.updateEmailResponse, nil
	}
	return new(userv1.UpdateEmailResponse), nil
}

func (c *fakeUserClient) MarkEmailVerified(_ context.Context, req *userv1.MarkEmailVerifiedRequest, _ ...grpc.CallOption) (*userv1.MarkEmailVerifiedResponse, error) {
	c.markEmailVerifiedRequest = req
	if c.markEmailVerifiedErr != nil {
		return nil, c.markEmailVerifiedErr
	}
	resp := new(userv1.MarkEmailVerifiedResponse)
	resp.SetOk(true)
	return resp, nil
}

func (c *fakeUserClient) GetUser(_ context.Context, _ *userv1.GetUserRequest, _ ...grpc.CallOption) (*userv1.GetUserResponse, error) {
	if c.getUserErr != nil {
		return nil, c.getUserErr
	}
	return c.getUserResponse, nil
}

func (c *fakeUserClient) CreateUser(_ context.Context, req *userv1.CreateUserRequest, _ ...grpc.CallOption) (*userv1.CreateUserResponse, error) {
	c.createUserRequest = req
	if c.createUserErr != nil {
		return nil, c.createUserErr
	}
	return c.createUserResponse, nil
}
