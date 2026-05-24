package service

import (
	"database/sql"
	log "github.com/sirupsen/logrus"

	"fizz/internal/common"
	"fizz/internal/domain"
)

type ServiceListItemResponse struct {
	ServiceName string                 `json:"serviceName"`
	Instances   []ServiceInstanceDto  `json:"instances"`
}

type ServiceInstanceDto struct {
	ID     string `json:"id"`
	Scheme string `json:"scheme"`
	Host   string `json:"host"`
	Port   int    `json:"port"`
}

type ServiceConfigService struct {
	serviceRepo         *domain.ServiceRepository
	serviceInstanceRepo *domain.ServiceInstanceRepository
	jobTypeRepo         *domain.JobTypeRepository
}

func NewServiceConfigService(serviceRepo *domain.ServiceRepository,
	serviceInstanceRepo *domain.ServiceInstanceRepository,
	jobTypeRepo *domain.JobTypeRepository) *ServiceConfigService {
	return &ServiceConfigService{
		serviceRepo:         serviceRepo,
		serviceInstanceRepo: serviceInstanceRepo,
		jobTypeRepo:         jobTypeRepo,
	}
}

func (s *ServiceConfigService) Save(serviceName string) error {
	_, err := s.serviceRepo.FindByServiceName(serviceName)
	if err == nil {
		log.WithField("serviceName", serviceName).Info("Service already exists")
		return nil
	}
	if err != sql.ErrNoRows {
		return err
	}

	entity := &domain.ServiceEntity{
		ID:          common.Uuid7Hex(),
		ServiceName: serviceName,
	}
	if err := s.serviceRepo.Save(entity); err != nil {
		return err
	}

	log.WithField("serviceName", serviceName).Info("Service created")
	return nil
}

func (s *ServiceConfigService) List() ([]ServiceListItemResponse, error) {
	services, err := s.serviceRepo.FindAll()
	if err != nil {
		return nil, err
	}

	var result []ServiceListItemResponse
	for _, svc := range services {
		instances, err := s.serviceInstanceRepo.FindAllByServiceName(svc.ServiceName)
		if err != nil {
			return nil, err
		}

		instanceDtos := make([]ServiceInstanceDto, 0, len(instances))
		for _, inst := range instances {
			instanceDtos = append(instanceDtos, ServiceInstanceDto{
				ID:     inst.ID,
				Scheme: inst.Scheme,
				Host:   inst.Host,
				Port:   inst.Port,
			})
		}

		result = append(result, ServiceListItemResponse{
			ServiceName: svc.ServiceName,
			Instances:   instanceDtos,
		})
	}

	return result, nil
}

func (s *ServiceConfigService) Delete(serviceName string) error {
	_, err := s.serviceRepo.FindByServiceName(serviceName)
	if err != nil {
		if err == sql.ErrNoRows {
			return common.NewBusinessError(404, "Service not found: "+serviceName)
		}
		return err
	}

	jobTypes, err := s.jobTypeRepo.FindAllByServiceName(serviceName)
	if err != nil {
		return err
	}
	if len(jobTypes) > 0 {
		return common.NewBusinessError(409,
			"Cannot delete service '"+serviceName+"': referenced by job types")
	}

	instances, err := s.serviceInstanceRepo.FindAllByServiceName(serviceName)
	if err != nil {
		return err
	}
	if len(instances) > 0 {
		return common.NewBusinessError(409,
			"Cannot delete service '"+serviceName+"': referenced by service instances")
	}

	if err := s.serviceRepo.DeleteByServiceName(serviceName); err != nil {
		return err
	}

	log.WithField("serviceName", serviceName).Info("Service deleted")
	return nil
}
