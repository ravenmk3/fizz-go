package service

import (
	"database/sql"
	log "github.com/sirupsen/logrus"

	"fizz/internal/common"
	"fizz/internal/domain"
)

type SaveServiceInstanceRequest struct {
	ServiceName string  `json:"serviceName"`
	Scheme      *string `json:"scheme,omitempty"`
	Host        string  `json:"host"`
	Port        int     `json:"port"`
}

type ServiceInstanceService struct {
	serviceRepo         *domain.ServiceRepository
	serviceInstanceRepo *domain.ServiceInstanceRepository
}

func NewServiceInstanceService(serviceRepo *domain.ServiceRepository,
	serviceInstanceRepo *domain.ServiceInstanceRepository) *ServiceInstanceService {
	return &ServiceInstanceService{
		serviceRepo:         serviceRepo,
		serviceInstanceRepo: serviceInstanceRepo,
	}
}

func (s *ServiceInstanceService) Save(req SaveServiceInstanceRequest) (*domain.ServiceInstanceEntity, error) {
	_, err := s.serviceRepo.FindByServiceName(req.ServiceName)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, common.NewBusinessError(404, "Service not found: "+req.ServiceName)
		}
		return nil, err
	}

	scheme := "http"
	if req.Scheme != nil && *req.Scheme != "" {
		scheme = *req.Scheme
	}

	entity := &domain.ServiceInstanceEntity{
		ID:          common.Uuid7Hex(),
		ServiceName: req.ServiceName,
		Scheme:      scheme,
		Host:        req.Host,
		Port:        req.Port,
	}
	if err := s.serviceInstanceRepo.Save(entity); err != nil {
		return nil, err
	}

	log.WithFields(log.Fields{"id": entity.ID, "serviceName": req.ServiceName}).Info("Service instance created")
	return entity, nil
}

func (s *ServiceInstanceService) List(serviceName *string) ([]domain.ServiceInstanceEntity, error) {
	if serviceName != nil && *serviceName != "" {
		return s.serviceInstanceRepo.FindAllByServiceName(*serviceName)
	}
	return s.serviceInstanceRepo.FindAll()
}

func (s *ServiceInstanceService) Delete(id string) error {
	_, err := s.serviceInstanceRepo.FindByID(id)
	if err != nil {
		if err == sql.ErrNoRows {
			return common.NewBusinessError(404, "Service instance not found: "+id)
		}
		return err
	}

	if err := s.serviceInstanceRepo.DeleteByID(id); err != nil {
		return err
	}

	log.WithField("id", id).Info("Service instance deleted")
	return nil
}
